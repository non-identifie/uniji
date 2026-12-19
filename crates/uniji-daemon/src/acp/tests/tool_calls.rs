use super::*;

/// The `_ => return` this fold replaces: a tool call never crossed the
/// daemon boundary, so no client could render one.
#[tokio::test]
async fn a_tool_call_becomes_a_transcript_entry() {
    let entries = folded(vec![SessionUpdate::ToolCall(
        AcpToolCall::new("call_1", "Read src/lib.rs")
            .kind(ToolKind::Read)
            .status(AcpToolCallStatus::Pending),
    )])
    .await;

    assert_eq!(entries.len(), 1);
    assert!(is_call(&entries[0]), "a tool call is an entry now");
    let call = wire(&entries[0]);
    assert_eq!(call["toolCallId"], "call_1");
    assert_eq!(call["title"], "Read src/lib.rs");
    assert_eq!(call["kind"], "read");
    assert_eq!(call["status"], "pending");
}

/// An update names the *tool call*; the daemon maps that to the entry it
/// minted and replaces the whole body. No second entry is created.
#[tokio::test]
async fn a_tool_call_update_mutates_the_entry_rather_than_adding_one() {
    let entries = folded(vec![
        SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Read src/lib.rs").status(AcpToolCallStatus::Pending),
        ),
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_1",
            ToolCallUpdateFields::new().status(AcpToolCallStatus::Completed),
        )),
    ])
    .await;

    assert_eq!(entries.len(), 1, "the update mutates, it does not append");
    assert!(is_call(&entries[0]), "still a tool call");
    let call = wire(&entries[0]);
    assert_eq!(call["status"], "completed");
    assert_eq!(
        call["title"], "Read src/lib.rs",
        "a field the update did not name is carried forward, not blanked"
    );
}

/// Output and locations carry forward the same way, and are *replaced*
/// rather than extended when an update does name them — ACP's own rule for
/// its collections.
#[tokio::test]
async fn an_update_replaces_the_collections_it_names_and_keeps_the_rest() {
    let entries = folded(vec![
        SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Read src/lib.rs")
                .kind(ToolKind::Read)
                .locations(vec![ToolCallLocation::new("/tmp/src/lib.rs")])
                .content(vec!["first".to_string().into()]),
        ),
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_1",
            ToolCallUpdateFields::new().content(vec!["second".to_string().into()]),
        )),
    ])
    .await;

    let call = wire(&entries[0]);
    assert_eq!(
        call["content"],
        json!([{"type": "content", "content": {"type": "text", "text": "second"}}])
    );
    assert_eq!(call["locations"], json!([{"path": "/tmp/src/lib.rs"}]));
    assert_eq!(call["kind"], "read");
}

/// The carry-forward, pinned against the two fields whose *defaults* would
/// otherwise hide a blanking bug: a blanked status reads `pending` and a
/// blanked output reads empty, which is exactly what a fixture built from
/// defaults produces either way. So the held body carries `in_progress` and
/// real output, and the update under test names neither.
#[tokio::test]
async fn an_update_carries_forward_the_status_and_output_it_does_not_name() {
    let entries = folded(vec![
        SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Run the tests")
                .kind(ToolKind::Execute)
                .status(AcpToolCallStatus::InProgress)
                .content(vec!["12 passed".to_string().into()]),
        ),
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_1",
            ToolCallUpdateFields::new().title("Ran the tests".to_string()),
        )),
    ])
    .await;

    let call = wire(&entries[0]);
    assert_eq!(call["title"], "Ran the tests", "the one field it did name");
    assert_eq!(
        call["status"], "in_progress",
        "unnamed, so carried forward — not reset to the default `pending`"
    );
    assert_eq!(
        call["content"],
        json!([{"type": "content", "content": {"type": "text", "text": "12 passed"}}]),
        "unnamed, so carried forward — not blanked to an empty output"
    );
}

#[tokio::test]
async fn a_calls_text_blocks_lift_into_one_item_on_separate_lines() {
    let entries = folded(vec![SessionUpdate::ToolCall(
        AcpToolCall::new("call_1", "Fetch a page")
            .kind(ToolKind::Fetch)
            .status(AcpToolCallStatus::Failed)
            .content(vec![
                "partial result".to_string().into(),
                "Request failed".to_string().into(),
            ]),
    )])
    .await;

    assert_eq!(
        wire(&entries[0])["content"],
        json!([{"type": "content", "content": {"type": "text",
            "text": "partial result\nRequest failed"}}])
    );
}

/// An update for a call the fold never saw opens an entry rather than
/// vanishing — an adapter is free to send one, and dropping it is the
/// silent-discard behaviour this fold exists to end.
#[tokio::test]
async fn an_update_for_an_unseen_call_still_lands() {
    let entries = folded(vec![SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
        "call_9",
        ToolCallUpdateFields::new()
            .title("Ran a command".to_string())
            .status(AcpToolCallStatus::InProgress),
    ))])
    .await;

    assert_eq!(entries.len(), 1);
    assert!(is_call(&entries[0]), "an unseen update opens a call");
    let call = wire(&entries[0]);
    assert_eq!(call["toolCallId"], "call_9");
    assert_eq!(call["title"], "Ran a command");
    assert_eq!(call["status"], "in_progress");
}

/// The mapping obligation, made visible.
///
/// This test decodes real ACP v1 JSON through the SDK's own `Deserialize`
/// and the daemon's actual [`handle_update`], and pins the v2 items
/// that come out. A failure here after a
/// `cargo update -p agent-client-protocol-schema` is the test working, not
/// breaking.
#[tokio::test]
async fn the_acp_tool_call_lifecycle_lifts_into_v2_items() {
    let entries = folded(acp_fixture_updates()).await;

    let kinds: Vec<&str> = entries
        .iter()
        .map(|entry| entry.body.session_update())
        .collect();
    assert_eq!(
        kinds,
        [
            "agent_message",
            "tool_call_update",
            "tool_call_update",
            "plan_update"
        ],
        "one message, two tool calls, and the plan; the diff is inside the first call"
    );

    assert_eq!(
        entries[0].body,
        agent_chunks("m1", &["Reading ", "the file now."]),
        "the message survives a tool call landing inside it"
    );

    let first = wire(&entries[1]);
    assert_eq!(first["toolCallId"], "call_1");
    assert_eq!(first["kind"], "read");
    assert_eq!(first["status"], "completed", "the last update wins");
    assert_eq!(
        first["content"][0],
        json!({"type": "content", "content": {"type": "text", "text": "fn main() {}"}})
    );
    assert_eq!(first["content"][1]["type"], "diff");
    assert_eq!(
        first["content"][1]["changes"],
        json!([{"operation": "modify", "path": "/tmp/project/src/lib.rs", "fileType": "text"}])
    );
    let patch = first["content"][1]["patch"]["text"]
        .as_str()
        .expect("the diff carries a patch");
    assert!(
        patch.starts_with("diff --git /tmp/project/src/lib.rs /tmp/project/src/lib.rs\n"),
        "{patch}"
    );
    assert!(
        patch.ends_with(" fn main() {\n-    old();\n+    new();\n }\n"),
        "{patch}"
    );
    assert_eq!(
        first["locations"],
        json!([{"path": "/tmp/project/src/lib.rs"}])
    );
    assert_eq!(
        first["title"], "Read src/lib.rs",
        "a field no update named carried forward"
    );

    let second = wire(&entries[2]);
    assert_eq!(
        second["kind"], "other",
        "an unheard-of kind degrades rather than failing the entry"
    );
    assert_eq!(
        second["status"], "pending",
        "ACP v1's schema defaults an unrecognised status to `pending` on decode \
         (`DefaultOnError`), before the fold ever runs"
    );

    assert_eq!(
        wire(&entries[3])["plan"],
        json!({"type": "items", "planId": "plan-4", "entries": [
            {"content": "step one", "priority": "high", "status": "pending"}
        ]})
    );
}

#[tokio::test]
async fn a_write_over_an_existing_file_reaches_the_wire_as_a_modify() {
    let entries = folded(vec![SessionUpdate::ToolCall(
        AcpToolCall::new("call_1", "Write a.rs")
            .kind(ToolKind::Edit)
            .content(vec![ToolCallContent::Diff(
                AcpDiff::new("/tmp/a.rs", "new\n").old_text(""),
            )]),
    )])
    .await;

    let call = wire(&entries[0]);
    assert_eq!(
        call["content"],
        json!([{
            "type": "diff",
            "changes": [{"operation": "modify", "path": "/tmp/a.rs", "fileType": "text"}],
            "patch": {
                "format": "git_patch",
                "text": "diff --git /tmp/a.rs /tmp/a.rs\n--- /tmp/a.rs\n+++ /tmp/a.rs\n@@ -0,0 +1 @@\n+new\n"
            }
        }]),
        "the file existed, empty: its patch starts from line zero yet is no add"
    );
}

#[tokio::test]
async fn a_tool_calls_diff_is_in_its_content_not_an_entry_of_its_own() {
    let entries = folded(vec![SessionUpdate::ToolCall(
        AcpToolCall::new("call_1", "Write a.rs")
            .kind(ToolKind::Edit)
            .content(vec![ToolCallContent::Diff(AcpDiff::new(
                "/tmp/a.rs",
                "a\n",
            ))]),
    )])
    .await;

    assert_eq!(entries.len(), 1, "{entries:?}");
    let call = wire(&entries[0]);
    assert_eq!(
        call["content"],
        json!([{
            "type": "diff",
            "changes": [{"operation": "add", "path": "/tmp/a.rs", "fileType": "text"}],
            "patch": {
                "format": "git_patch",
                "text": "diff --git /tmp/a.rs /tmp/a.rs\nnew file mode 100644\n--- /dev/null\n+++ /tmp/a.rs\n@@ -0,0 +1 @@\n+a\n"
            }
        }])
    );
}

/// ACP's content array is a complete replacement, so a revised diff
/// replaces the one before it rather than joining it.
#[tokio::test]
async fn a_re_sent_diff_replaces_the_calls_content() {
    let diff = |new: &str| ToolCallContent::Diff(AcpDiff::new("/tmp/a.rs", new).old_text("a\n"));
    let entries = folded(vec![
        SessionUpdate::ToolCall(
            AcpToolCall::new("call_1", "Edit a.rs")
                .kind(ToolKind::Edit)
                .status(AcpToolCallStatus::InProgress)
                .content(vec![diff("b\n")]),
        ),
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_1",
            ToolCallUpdateFields::new()
                .status(AcpToolCallStatus::Completed)
                .content(vec![diff("c\n")]),
        )),
    ])
    .await;

    assert_eq!(entries.len(), 1, "{entries:?}");
    let content = wire(&entries[0])["content"].clone();
    assert_eq!(content.as_array().map(Vec::len), Some(1), "{content}");
    let patch = content[0]["patch"]["text"].as_str().unwrap_or_default();
    assert!(patch.ends_with("-a\n+c\n"), "{patch}");
}

/// An update that changes nothing sends no patch at all, not a
/// patch carrying only the call's id.
#[tokio::test]
async fn an_unchanged_update_emits_nothing() {
    let call = AcpToolCall::new("call_1", "Read a.rs")
        .kind(ToolKind::Read)
        .status(AcpToolCallStatus::InProgress);
    let (entries, events) = fold_publishing(
        &mut TurnState::default(),
        vec![
            SessionUpdate::ToolCall(call.clone()),
            SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
                "call_1",
                ToolCallUpdateFields::new().status(AcpToolCallStatus::InProgress),
            )),
            SessionUpdate::ToolCall(call),
        ],
    )
    .await;

    assert_eq!(entries.len(), 1, "{entries:?}");
    let updates = events
        .iter()
        .filter(|event| matches!(event, Event::TranscriptUpdate(_)))
        .count();
    assert_eq!(updates, 0, "{events:?}");
}

/// ACP v1 plans carry no id: the session has one plan, and a revision
/// patches it where it was first announced.
#[tokio::test]
async fn a_revised_plan_patches_the_sessions_one_plan_entry() {
    let plan = |status| {
        SessionUpdate::Plan(AcpPlan::new(vec![AcpPlanEntry::new(
            "read the fold",
            PlanEntryPriority::High,
            status,
        )]))
    };
    let entries = folded(vec![
        plan(PlanEntryStatus::Pending),
        SessionUpdate::AgentMessageChunk(idless("Reading.")),
        plan(PlanEntryStatus::Completed),
    ])
    .await;

    assert_eq!(entries.len(), 2, "{entries:?}");
    assert_eq!(
        wire(&entries[0])["plan"],
        json!({"type": "items", "planId": "plan-1", "entries": [
            {"content": "read the fold", "priority": "high", "status": "completed"}
        ]})
    );
}

#[tokio::test]
async fn a_relayed_tool_call_reaches_the_extension_annotator() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (state, _events) = crate::testing::harness_at(
        dir.path().join("sessions"),
        vec![("stub".to_string(), failing_runner())],
    );
    let stub = Arc::new(crate::extension::stub::StubExtension::default());
    state.extensions.link(vec![stub.clone()]);
    let session_id = "stub:review";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    let sink = DaemonSink {
        session_id,
        transcript: &transcript,
        state: &state,
    };
    let mut turn = TurnState::default();
    for update in [
        SessionUpdate::ToolCall(AcpToolCall::new("call_1", "mcp__uniji-review__post")),
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call_1",
            ToolCallUpdateFields::new()
                .status(AcpToolCallStatus::Completed)
                .content(vec![ToolCallContent::from("Posted.".to_string())]),
        )),
    ] {
        handle_update(&sink, update.into(), &mut turn).await;
    }

    let annotated = stub.calls();
    assert!(!annotated.is_empty(), "the update reached no annotator");
    assert!(
        annotated.iter().all(|call| call == "annotate stub:review"),
        "{annotated:?}"
    );
}
