//! `read_reply`, over the daemon's socket.

use uniji_protocol::entry::{EntryBody, TranscriptEntry, v2};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt as _};
use uniji_protocol::request::ClientRequest;

use super::reply::ANSWERED;
use super::tests::{Daemon, bound_agent, call, daemon, other_session, refusal, text};

/// Adds a turn holding one reply of `length` characters and its closing words.
async fn replied(daemon: &Daemon, id: &str, turn: u64, length: usize) {
    let sessions = daemon.state.sessions.lock().await;
    let mut held = sessions[id].transcript.lock().await;
    let words = format!("{}end of {turn}", "x".repeat(length));
    let reply = v2::AgentMessage::new(format!("m{turn}")).content(vec![words.into()]);
    let next = held.last().map_or(1, |entry| entry.id + 1);
    held.push(TranscriptEntry {
        id: next,
        turn,
        recorded_at: 1,
        updated_at: 0,
        body: EntryBody::AgentMessage(reply),
    });
}

#[tokio::test]
async fn read_reply_answers_the_turns_asked_for_and_says_earlier_ones_exist() {
    let daemon = daemon().await;
    let other = other_session(&daemon).await;
    for turn in 0..3 {
        replied(&daemon, &other, turn, 0).await;
    }
    let agent = bound_agent(&daemon).await;
    let read = async |turns: u32| {
        let args = serde_json::json!({"id": other, "turns": turns});
        agent
            .call_tool(call("read_reply", &args))
            .await
            .expect("answered")
    };

    assert_eq!(
        text(&read(2).await),
        "(earlier turns exist)\n\n=== Turn 1 ===\n\nReply:\nend of 1\n\n\
         === Turn 2 ===\n\nReply:\nend of 2"
    );
    let every = text(&read(9).await);
    assert!(every.starts_with("=== Turn 0 ==="), "{every}");
    let refused = refusal(&read(0).await);
    assert!(refused.contains("nonzero"), "{refused}");
    daemon.gate.open();
}

#[tokio::test]
async fn read_reply_says_a_running_turn_is_running() {
    let daemon = daemon().await;
    let other = other_session(&daemon).await;
    let prompt = PromptRequest::text(other.clone(), "take a while".to_string());
    uniji_daemon::ipc::handle_request(ClientRequest::Prompt(prompt), &daemon.state)
        .await
        .expect("accepted");
    let agent = bound_agent(&daemon).await;

    let args = serde_json::json!({"id": other, "turns": 1});
    let read = agent
        .call_tool(call("read_reply", &args))
        .await
        .expect("answered");

    let read = text(&read);
    assert!(
        read.starts_with("(the last turn is still running)\n\n=== Turn "),
        "{read}"
    );
    assert!(
        read.ends_with(", running ===\n\nPrompt:\ntake a while"),
        "{read}"
    );
    daemon.gate.open();
}

#[tokio::test]
async fn read_reply_cuts_a_long_answer_and_says_so() {
    let daemon = daemon().await;
    let other = other_session(&daemon).await;
    replied(&daemon, &other, 0, ANSWERED).await;
    let agent = bound_agent(&daemon).await;

    for (args, turns) in [
        (serde_json::json!({"id": other}), ""),
        (serde_json::json!({"id": other, "turns": 4}), " --turns 1"),
    ] {
        let read = agent
            .call_tool(call("read_reply", &args))
            .await
            .expect("answered");

        let read = text(&read);
        let (note, kept) = read.split_once("\n\n").expect("a note");
        assert!(note.contains("characters are cut"), "{note}");
        let whole = format!("`uniji session tail {other}{turns}`");
        assert!(note.contains(&whole), "{note}");
        assert_eq!(kept.chars().count(), ANSWERED);
        assert!(kept.ends_with("end of 0"));
    }
    daemon.gate.open();
}
