//! A prompt still running when its editor loads the session again.

use super::ending::Wiretap;
use super::*;

/// The editor starts over on the transcript, its own prompts included: the running one replayed,
/// and the one still queued shown once its turn starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_running_when_its_session_is_loaded_is_answered_by_its_own_turn() {
    let fixture = Fixture::new().await;
    let (_child, mut editor) = another_editor(&fixture).await;
    let session = new_session(&fixture, &mut editor).await;
    let running = prompt(&mut editor, &session).await;
    until_handed(&fixture.state, &session).await;
    until_titled(&mut editor, "go").await;
    let queued = prompt(&mut editor, &session).await;

    let (replay, _) = editor.call("session/load", load(&fixture, &session)).await;
    assert_eq!(said(&replay, "user_message_chunk"), "go", "{replay:?}");

    editor
        .notify("session/cancel", json!({"sessionId": session}))
        .await;
    let (mut shown, cancelled) = editor.until(&running).await;
    assert_eq!(
        cancelled["result"]["stopReason"], "cancelled",
        "{cancelled}"
    );
    fixture.gate.open();
    let (turn, answer) = editor.until(&queued).await;
    assert_eq!(answer["result"]["stopReason"], "end_turn", "{answer}");
    shown.extend(turn);
    assert_eq!(said(&shown, "user_message_chunk"), "go", "{shown:?}");
}

/// The daemon leaves a turn's `idle` out when the transcript it replays already holds the turn's
/// end, so the prompt is answered from the replay, and the one queued behind it by its own turn.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_whose_turn_ends_while_its_session_loads_is_answered_from_the_replay() {
    let fixture = Fixture::new().await;
    let mut lost = false;
    let tap = Wiretap::on(&fixture, move |message| {
        let ends = message["params"]["update"]["sessionUpdate"] == "state_update"
            && message["params"]["update"]["stopReason"].is_string();
        ends && !std::mem::replace(&mut lost, true)
    });
    let mut child = tap.bridge(&fixture);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;
    let first = prompt(&mut editor, &session).await;
    until_handed(&fixture.state, &session).await;
    let second = prompt(&mut editor, &session).await;
    let (_other, mut other) = another_editor(&fixture).await;
    other.call("session/load", load(&fixture, &session)).await;

    tap.hold("session/resume");
    let loading = editor.send("session/load", load(&fixture, &session)).await;
    tap.reached().await;
    other
        .notify("session/cancel", json!({"sessionId": session}))
        .await;
    until_kept(&fixture.state, &session, "_sh.uniji/turn_end").await;
    tap.release();
    editor.until(&loading).await;
    let (_, cancelled) = editor.until(&first).await;
    assert_eq!(
        cancelled["result"]["stopReason"], "cancelled",
        "{cancelled}"
    );
    fixture.gate.open();
    ended(&mut editor, &second).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_second_load_waits_for_the_first_and_the_prompt_for_its_turn() {
    let fixture = Fixture::new().await;
    let (_child, mut editor) = another_editor(&fixture).await;
    let session = new_session(&fixture, &mut editor).await;
    let running = prompt(&mut editor, &session).await;
    until_handed(&fixture.state, &session).await;
    until_titled(&mut editor, "go").await;

    let first = editor.send("session/load", load(&fixture, &session)).await;
    let second = editor.send("session/load", load(&fixture, &session)).await;
    for loading in [first, second] {
        let (replay, _) = editor.until(&loading).await;
        assert_eq!(said(&replay, "user_message_chunk"), "go", "{replay:?}");
    }
    editor
        .notify("session/cancel", json!({"sessionId": session}))
        .await;
    let (_, cancelled) = editor.until(&running).await;
    assert_eq!(
        cancelled["result"]["stopReason"], "cancelled",
        "{cancelled}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_relayed_prompt_running_when_its_transcript_is_read_is_answered_by_its_own_turn() {
    let fixture = Fixture::new().await;
    let raised = message("raised meanwhile");
    let relayed = Relayed::gated(&fixture.state, Replay::Refused { raised }, Gate::closed());
    let remote = relayed.session(&fixture.cwd).await;
    let (_child, mut editor) = another_editor(&fixture).await;
    editor.call("session/list", json!({})).await;
    editor.call("session/load", load(&fixture, &remote)).await;
    let running = prompt(&mut editor, &remote).await;
    until_handed(&relayed.state, &remote).await;
    until_titled(&mut editor, "go").await;

    let (replay, _) = editor.call("session/load", load(&fixture, &remote)).await;
    assert_eq!(said(&replay, "user_message_chunk"), "go", "{replay:?}");
    editor
        .notify("session/cancel", json!({"sessionId": remote}))
        .await;
    let (_, cancelled) = editor.until(&running).await;
    assert_eq!(
        cancelled["result"]["stopReason"], "cancelled",
        "{cancelled}"
    );
}

/// The question reaches the bridge while the load waits on its list, and is withdrawn before
/// the load is answered.
#[tokio::test(flavor = "multi_thread")]
async fn a_question_withdrawn_while_its_session_loads_is_never_asked() {
    let fixture = Fixture::running(asking_stub_runner(
        "stub",
        PermissionLog::new(),
        StubProposal::default(),
    ))
    .await;
    let (_first, mut first) = another_editor(&fixture).await;
    let session = new_session(&fixture, &mut first).await;
    let turn = prompt(&mut first, &session).await;
    let live = first.asked("session/request_permission").await;

    let tap = Wiretap::on(&fixture, |_| false);
    let mut child = tap.bridge(&fixture);
    let mut second = Editor::on(&mut child);
    second.initialize_showing(json!({"subagents": {}})).await;
    second.call("session/list", json!({})).await;
    tap.hold("session/list");
    let loading = second.send("session/load", load(&fixture, &session)).await;
    tap.reached().await;
    first
        .answer(
            &live,
            json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
        )
        .await;
    ended(&mut first, &turn).await;
    tap.release();

    second.until(&loading).await;
    second.call("session/list", json!({})).await;
}
