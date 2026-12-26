//! An agent's terminals, as an editor that draws them and one that does not are sent them.

use super::*;

fn metas<'a>(updates: impl IntoIterator<Item = &'a Value>) -> Vec<&'a Value> {
    updates
        .into_iter()
        .filter_map(|update| update.get("_meta"))
        .collect()
}

fn console_blocks(updates: &[Value]) -> Vec<&str> {
    updates
        .iter()
        .filter(|update| update["sessionUpdate"] == "tool_call_update")
        .filter_map(|update| update["content"][0]["content"]["text"].as_str())
        .collect()
}

fn draws_terminals() -> Value {
    json!({"_meta": {"terminal_output": true}})
}

/// A terminal an agent owns reaches an editor declaring `_meta.terminal_output` as `_meta`
/// on the call that names it, and any other editor as a `console` code block in that call's
/// content, resent whole as the output grows; live, and on a `session/load`.
#[tokio::test(flavor = "multi_thread")]
async fn an_agents_terminal_reaches_each_editor_as_it_declares_it() {
    let fixture = Fixture::new().await;
    let mut drawing = fixture.bridge();
    let mut draws = Editor::on(&mut drawing);
    draws.initialize_showing(draws_terminals()).await;
    let session = new_session(&fixture, &mut draws).await;

    let mut plain = fixture.bridge();
    let mut reads = Editor::on(&mut plain);
    reads.initialize().await;
    reads.call("session/list", json!({})).await;
    reads
        .call(
            "session/load",
            json!({"sessionId": session, "cwd": fixture.cwd, "mcpServers": []}),
        )
        .await;

    let state = &fixture.state;
    let terminal = json!({"sessionUpdate": "terminal_update", "terminalId": "term_1",
        "command": "ls", "cwd": fixture.cwd});
    let terminal_entry = record(state, &session, terminal.clone()).await;
    record(
        state,
        &session,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_1", "title": "ls",
        "kind": "execute", "status": "in_progress",
        "content": [{"type": "terminal", "terminalId": "term_1"}]}),
    )
    .await;
    append(state, &session, terminal_entry, json!("b25lCg==")).await;
    append(state, &session, terminal_entry, json!("dHdvCg==")).await;
    let mut exited = terminal;
    exited["output"] = json!({"data": "b25lCnR3bwo="});
    exited["exitStatus"] = json!({"exitCode": 0});
    replace(state, &session, terminal_entry, exited).await;
    record(state, &session, message("done")).await;

    let info = json!({"terminal_info": {"terminal_id": "term_1", "cwd": fixture.cwd}});
    let first = json!({"terminal_output": {"terminal_id": "term_1", "data": "one\n"}});
    let second = json!({"terminal_output": {"terminal_id": "term_1", "data": "two\n"}});
    let exit = json!({"terminal_exit": {"terminal_id": "term_1", "exit_code": 0, "signal": null}});

    let live = until_said(&mut draws, "done").await;
    assert_eq!(metas(&live), [&info, &first, &second, &exit], "{live:?}");
    let call = of_kind(&live, "tool_call");
    assert_eq!(
        call[0]["content"],
        json!([{"type": "terminal", "terminalId": "term_1"}])
    );

    let live = until_said(&mut reads, "done").await;
    assert!(metas(&live).is_empty(), "{live:?}");
    assert_eq!(
        console_blocks(&live),
        ["```console\none\n```", "```console\none\ntwo\n```"],
        "{live:?}"
    );

    let replay = replayed_for(&fixture, &session, draws_terminals()).await;
    let call = of_kind(&replay, "tool_call");
    assert_eq!(call.len(), 1, "{replay:?}");
    assert_eq!(call[0]["_meta"], info, "{replay:?}");
    assert_eq!(
        call[0]["content"],
        json!([{"type": "terminal", "terminalId": "term_1"}])
    );
    let read = of_kind(&replay, "tool_call_update");
    let whole = json!({
        "terminal_output": {"terminal_id": "term_1", "data": "one\ntwo\n"},
        "terminal_exit": exit["terminal_exit"],
    });
    assert_eq!(
        metas(read),
        [&whole],
        "the output and exit follow the call on an update: {replay:?}"
    );

    let replay = replayed_for(&fixture, &session, json!({})).await;
    let call = of_kind(&replay, "tool_call");
    assert!(call[0].get("_meta").is_none(), "{replay:?}");
    assert_eq!(
        call[0]["content"][0]["content"]["text"], "```console\none\ntwo\n```",
        "{replay:?}"
    );
}

/// A terminal the daemon opens on a call the editor already shows, as a background shell's is,
/// is announced by sending the call again: an update cannot register a terminal.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_opened_on_a_shown_call_announces_it_with_the_call() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize_showing(draws_terminals()).await;
    let session = new_session(&fixture, &mut editor).await;

    let state = &fixture.state;
    let call = json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_2",
        "title": "sleep 60", "kind": "execute", "status": "in_progress"});
    let entry = record(state, &session, call.clone()).await;
    record(
        state,
        &session,
        json!({"sessionUpdate": "terminal_update", "terminalId": "call_2"}),
    )
    .await;
    let mut shown = call;
    shown["content"] = json!([{"type": "terminal", "terminalId": "call_2"}]);
    replace(state, &session, entry, shown).await;
    record(state, &session, message("done")).await;

    let live = until_said(&mut editor, "done").await;
    let calls = of_kind(&live, "tool_call");
    assert_eq!(calls.len(), 2, "{live:?}");
    assert!(calls[0].get("_meta").is_none(), "{live:?}");
    assert_eq!(
        calls[1]["_meta"],
        json!({"terminal_info": {"terminal_id": "call_2"}}),
        "{live:?}"
    );
    assert_eq!(calls[1]["title"], "sleep 60", "{live:?}");
    assert_eq!(calls[1]["content"][0]["terminalId"], "call_2", "{live:?}");
}

/// An editor refuses a call naming a terminal it was not told of, so the call is sent without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_terminal_the_session_does_not_hold_is_left_off_its_call() {
    let fixture = Fixture::new().await;
    let mut child = fixture.bridge();
    let mut editor = Editor::on(&mut child);
    editor.initialize_showing(draws_terminals()).await;
    let session = new_session(&fixture, &mut editor).await;

    let state = &fixture.state;
    let call = json!({"sessionUpdate": "tool_call_update", "toolCallId": "call_3", "title": "ls",
        "kind": "execute", "status": "in_progress",
        "content": [{"type": "terminal", "terminalId": "gone"}]});
    let entry = record(state, &session, call.clone()).await;
    let mut ended = call;
    ended["status"] = "completed".into();
    ended["content"] = json!([{"type": "content", "content": {"type": "text", "text": "ran"}},
        {"type": "terminal", "terminalId": "gone"}]);
    replace(state, &session, entry, ended).await;
    record(state, &session, message("done")).await;

    let ran = json!([{"type": "content", "content": {"type": "text", "text": "ran"}}]);
    let live = until_said(&mut editor, "done").await;
    let calls = of_kind(&live, "tool_call");
    assert_eq!(calls.len(), 1, "{live:?}");
    assert_eq!(calls[0]["title"], "ls", "{live:?}");
    assert!(calls[0].get("content").is_none(), "{live:?}");
    assert_eq!(
        of_kind(&live, "tool_call_update")[0]["content"],
        ran,
        "{live:?}"
    );

    let replay = replayed_for(&fixture, &session, draws_terminals()).await;
    assert_eq!(
        of_kind(&replay, "tool_call")[0]["content"],
        ran,
        "{replay:?}"
    );
}
