//! A prompt whose server is lost while the agent may still be working on it.

use super::ending::Wiretap;
use super::*;

/// A translator whose link to its server drops lets go of the turn: `idle`, with no stop reason.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_whose_server_is_lost_is_answered_with_an_error_and_not_an_end() {
    let fixture = Fixture::new().await;
    let tap = Wiretap::on(&fixture, |_| false);
    let mut child = tap.bridge(&fixture);
    let mut editor = Editor::on(&mut child);
    editor.initialize().await;
    let session = new_session(&fixture, &mut editor).await;
    let running = prompt(&mut editor, &session).await;
    until_handed(&fixture.state, &session).await;
    until_titled(&mut editor, "go").await;

    tap.add(
        json!({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": session, "update": {"sessionUpdate": "state_update", "state": "idle"}}}),
    );
    let (_, answer) = editor.until(&running).await;
    assert_eq!(answer["error"]["code"], -31004, "{answer}");
    let message = answer["error"]["message"].as_str().expect("a message");
    for part in [
        "server was lost",
        "may still be working",
        "Load the session",
    ] {
        assert!(message.contains(part), "{message}");
    }

    let (replay, _) = editor.call("session/load", load(&fixture, &session)).await;
    assert_eq!(said(&replay, "user_message_chunk"), "go", "{replay:?}");
    fixture.gate.open();
    let next = prompt(&mut editor, &session).await;
    ended(&mut editor, &next).await;
}

/// The daemon ends the turn before the session rests, so its server is not taken for lost.
#[tokio::test(flavor = "multi_thread")]
async fn a_prompt_whose_session_another_client_releases_is_answered_cancelled() {
    for method in ["session/close", "session/delete"] {
        let fixture = Fixture::new().await;
        let (_child, mut editor) = another_editor(&fixture).await;
        let session = new_session(&fixture, &mut editor).await;
        let running = prompt(&mut editor, &session).await;
        until_handed(&fixture.state, &session).await;

        let (_other, mut other) = another_editor(&fixture).await;
        other.call(method, json!({"sessionId": session})).await;

        let (_, answer) = editor.until(&running).await;
        assert_eq!(
            answer["result"]["stopReason"], "cancelled",
            "{method}: {answer}"
        );
    }
}
