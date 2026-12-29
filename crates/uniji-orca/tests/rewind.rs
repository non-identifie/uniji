//! `_sh.uniji/session/rewind`: which chats offer it and in what modes, the cut read back from the
//! journal, and what is said when Orca refuses or its answer is lost.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::{FakeOrca, recording};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{ContentBlock, PromptRequest};
use uniji_protocol::session::{RewindCapability, RewindDuringTurn, RewindMode, RewindRequest};
use uniji_server::backend::{Backend as _, LiveEvents, Withdrawal};

use crate::common::{
    bodies, connected, eventually, heard, message, opened, pairs, read, rows, session_id, turn,
    until,
};

fn two_turns() -> Vec<Value> {
    vec![
        message("u1", "user", "First"),
        turn("t1", "completed"),
        message("a1", "assistant", "One"),
        message("u2", "user", "Second"),
        turn("t2", "completed"),
        message("a2", "assistant", "Two"),
    ]
}

const FIRST_TURN: &[(&str, &str)] = &[
    ("user_message", "First"),
    ("agent_message", "One"),
    ("_sh.uniji/turn_end", "end_turn"),
];

fn clear() -> Value {
    json!({"itemId": "clear", "body": {"kind": "status", "text": "Context cleared",
        "contextClear": {"operationId": "c1", "afterFence": 1, "clearedAt": 15}}})
}

fn rewindable() -> Value {
    json!({"models": [], "current": {}, "rewind": {"supported": true}})
}

/// An opened chat holding `journal` that can rewind.
async fn chat(journal: Vec<Value>) -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), journal);
    fake.options(&session_id(), rewindable());
    let hub = connected(&fake).await;
    opened(&hub).await;
    (fake, hub)
}

async fn rewind(hub: &Hub, to: &str, mode: RewindMode) -> Result<Value, RpcError> {
    hub.rewind(RewindRequest {
        session_id: session_id(),
        message_id: to.to_string(),
        mode,
    })
    .await
}

async fn granted(hub: &Hub) -> Option<RewindCapability> {
    rows(hub).await[0].uniji.capabilities.rewind.clone()
}

/// How many times the transcript was said replaced before now.
fn replaced(events: &mut LiveEvents) -> usize {
    let mut said = 0;
    while let Some(numbered) = futures::FutureExt::now_or_never(events.recv()) {
        let numbered = numbered.expect("an event");
        said += usize::from(matches!(numbered.emitted.0, Event::TranscriptReplaced(_)));
    }
    said
}

#[tokio::test]
async fn a_rewind_without_files_cuts_the_conversation() {
    let (fake, hub) = chat(two_turns()).await;
    let mut events = hub.greet().await;

    let reply = rewind(&hub, "u2", RewindMode::Conversation).await;

    assert_eq!(reply, Ok(json!({})));
    assert_eq!(replaced(&mut events), 1, "said once, before the reply");
    assert_eq!(read(&opened(&hub).await), pairs(FIRST_TURN));
    let sent = &fake.requests("agentSession.rewind")[0];
    assert_eq!(sent["itemId"], "u2");
    assert_eq!(sent["expectedEpoch"], "epoch-1");
    assert_eq!(sent.get("restoreFiles"), None, "older hosts refuse it");
}

#[tokio::test]
async fn a_rewind_with_files_has_orca_restore_them() {
    let (fake, hub) = chat(two_turns()).await;

    let reply = rewind(&hub, "u2", RewindMode::Both).await;

    assert_eq!(reply, Ok(json!({})));
    assert_eq!(
        fake.requests("agentSession.rewind")[0]["restoreFiles"],
        true
    );
    assert_eq!(read(&opened(&hub).await), pairs(FIRST_TURN));
}

#[tokio::test]
async fn a_rewind_past_a_context_clear_is_a_removal_and_keeps_the_rest() {
    let mut journal = two_turns();
    journal.insert(3, clear());
    let (fake, hub) = chat(journal).await;
    let mut events = hub.greet().await;

    let reply = rewind(&hub, "u2", RewindMode::Conversation).await;

    assert_eq!(reply, Ok(json!({})));
    assert_eq!(replaced(&mut events), 1);
    assert_eq!(read(&opened(&hub).await), pairs(FIRST_TURN));
    let refused = rewind(&hub, "u1", RewindMode::Conversation)
        .await
        .expect_err("behind the clear");
    assert_eq!(refused.reason(), Some("noForkPoint"), "{refused:?}");
    assert_eq!(read(&opened(&hub).await), pairs(FIRST_TURN));
    assert_eq!(fake.requests("agentSession.rewind").len(), 1);
}

#[tokio::test]
async fn a_second_rewind_names_the_epoch_and_fence_the_first_left() {
    let (fake, hub) = chat(two_turns()).await;

    rewind(&hub, "u2", RewindMode::Conversation).await.unwrap();
    rewind(&hub, "u1", RewindMode::Conversation).await.unwrap();

    let second = &fake.requests("agentSession.rewind")[1];
    assert_ne!(second["expectedEpoch"], "epoch-1");
    assert_eq!(second["envelope"]["expectedRuntimeFence"], 2);
    assert_eq!(read(&opened(&hub).await), Vec::new());
}

#[tokio::test]
async fn a_chat_offers_the_files_only_where_the_host_restores_them() {
    let (_fake, hub) = chat(two_turns()).await;
    assert_eq!(
        granted(&hub).await,
        Some(RewindCapability {
            modes: vec![RewindMode::Conversation, RewindMode::Both],
            during_turn: RewindDuringTurn::Refuse,
        })
    );

    let fake = FakeOrca::start().await;
    let mut status = recording()["status"].clone();
    status["capabilities"]
        .as_array_mut()
        .expect("capabilities")
        .retain(|capability| capability != "agent-session.rewind-files.v1");
    fake.replace_status(status);
    fake.journal(&session_id(), two_turns());
    fake.options(&session_id(), rewindable());
    let hub = connected(&fake).await;
    opened(&hub).await;
    assert_eq!(
        granted(&hub).await.expect("granted").modes,
        [RewindMode::Conversation]
    );
    let refused = rewind(&hub, "u2", RewindMode::Both)
        .await
        .expect_err("both");
    assert!(refused.is_rewind_unsupported(), "{refused:?}");
    assert_eq!(fake.requests("agentSession.rewind"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_chat_that_cannot_rewind_offers_none() {
    for rewind_support in [
        json!({"supported": false, "reason": "unsupported"}),
        Value::Null,
    ] {
        let fake = FakeOrca::start().await;
        fake.journal(&session_id(), two_turns());
        fake.options(
            &session_id(),
            json!({"models": [], "current": {}, "rewind": rewind_support}),
        );
        let hub = connected(&fake).await;
        opened(&hub).await;

        assert_eq!(granted(&hub).await, None);
        let refused = rewind(&hub, "u2", RewindMode::Conversation)
            .await
            .expect_err("refused");

        assert!(refused.is_rewind_unsupported(), "{refused:?}");
        assert_eq!(fake.requests("agentSession.rewind"), Vec::<Value>::new());
    }
}

#[tokio::test]
async fn work_in_hand_refuses_a_rewind() {
    let mut journal = two_turns();
    journal[4] = turn("t2", "running");
    let (fake, hub) = chat(journal).await;
    let refused = rewind(&hub, "u1", RewindMode::Conversation)
        .await
        .expect_err("a turn runs");
    assert_eq!(refused.code, error_code::TURN_RUNNING);
    assert_eq!(fake.requests("agentSession.rewind"), Vec::<Value>::new());

    let (fake, hub) = chat(two_turns()).await;
    fake.queue_sends();
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let waiting = tokio::spawn({
        let hub = Arc::clone(&hub);
        let prompt = PromptRequest::new(session_id(), vec![ContentBlock::from("Next")]);
        async move { hub.prompt(prompt, None, withdrawal).await }
    });
    queued.await.expect("Orca queued it");
    let refused = rewind(&hub, "u2", RewindMode::Conversation)
        .await
        .expect_err("a prompt waits");
    assert_eq!(refused.code, error_code::TURN_RUNNING);
    assert_eq!(fake.requests("agentSession.rewind"), Vec::<Value>::new());
    assert!(!waiting.is_finished(), "the prompt still waits");
    waiting.abort();

    let (fake, hub) = chat(two_turns()).await;
    fake.refuse_rewinds("busy");
    let refused = rewind(&hub, "u2", RewindMode::Conversation)
        .await
        .expect_err("a sub-agent runs");
    assert_eq!(refused.code, error_code::TURN_RUNNING);
}

#[tokio::test]
async fn a_message_that_is_no_prompt_is_no_fork_point() {
    let (fake, hub) = chat(two_turns()).await;

    for at in ["a1", "u9", "t1"] {
        let refused = rewind(&hub, at, RewindMode::Conversation)
            .await
            .expect_err(at);
        assert_eq!(refused.reason(), Some("noForkPoint"), "{at}: {refused:?}");
    }

    assert_eq!(fake.requests("agentSession.rewind"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_message_orca_cannot_rewind_before_is_never_asked_for() {
    let steered = |mut item: Value| {
        item["turnScope"] = json!({"kind": "turn", "turnItemId": "t1"});
        item
    };
    let automated = |mut item: Value| {
        item["body"]["origin"] = json!("automation-run");
        item
    };
    let marker = json!({"itemId": "orca:forked-from", "body": {"kind": "status",
        "presentation": "forked-from", "text": "Forked from it"}});
    let mut inherited = two_turns();
    inherited.push(marker);
    let mut joined = two_turns();
    joined[3] = steered(message("u2", "user", "Second"));
    let mut delivered = two_turns();
    delivered[3] = automated(message("u2", "user", "Second"));
    for (case, journal) in [
        ("inherited", inherited),
        ("steered", joined),
        ("an automation's", delivered),
    ] {
        let (fake, hub) = chat(journal).await;

        let refused = rewind(&hub, "u2", RewindMode::Conversation)
            .await
            .expect_err(case);

        assert_eq!(refused.reason(), Some("noForkPoint"), "{case}: {refused:?}");
        assert_eq!(
            fake.requests("agentSession.rewind"),
            Vec::<Value>::new(),
            "{case}"
        );
    }
}

#[tokio::test]
async fn a_cut_leaves_the_reading_its_kept_turns_stated_or_none() {
    let measured = |id: &str, used: u64| {
        let mut item = turn(id, "completed");
        item["body"]["contextUsage"] = json!({"used": {"kind": "report", "usedTokens": used,
            "windowTokens": 200_000, "capturedAt": used}});
        item
    };
    for (behind_clear, first, left) in [
        (false, measured("t1", 1000), Some(1000)),
        (true, measured("t1", 1000), Some(1000)),
        (false, turn("t1", "completed"), None),
        (true, turn("t1", "completed"), None),
    ] {
        let mut journal = vec![
            message("u1", "user", "First"),
            first,
            message("a1", "assistant", "One"),
            message("u2", "user", "Second"),
            measured("t2", 9000),
        ];
        if behind_clear {
            journal.insert(0, clear());
        }
        let (_fake, hub) = chat(journal).await;
        assert_eq!(rows(&hub).await[0].uniji.usage.as_ref().unwrap().used, 9000);

        rewind(&hub, "u2", RewindMode::Conversation).await.unwrap();

        let used = rows(&hub).await[0].uniji.usage.as_ref().map(|u| u.used);
        assert_eq!(used, left, "behind a clear: {behind_clear}");
    }
}

#[tokio::test]
async fn a_refused_rewind_changes_nothing_and_says_why() {
    for (reason, words) in [
        ("checkpoint-unavailable", "no copy of the files"),
        ("workspace-busy", "another chat"),
        ("git-index-locked", "Git"),
        ("stale-epoch", "changed meanwhile"),
        ("provider-refused", "provider-refused"),
    ] {
        let (fake, hub) = chat(two_turns()).await;
        fake.refuse_rewinds(reason);
        let before = read(&opened(&hub).await);
        let mut events = hub.greet().await;

        let refused = rewind(&hub, "u2", RewindMode::Both)
            .await
            .expect_err(reason);

        assert_eq!(refused.reason(), Some("agentFailed"), "{refused:?}");
        assert!(refused.message.contains(words), "{refused:?}");
        assert_eq!(replaced(&mut events), 0, "{reason}");
        assert_eq!(read(&opened(&hub).await), before);
    }
}

#[tokio::test]
async fn an_unconfirmed_rewind_reads_as_done() {
    let (fake, hub) = chat(two_turns()).await;
    fake.refuse_rewinds("outcome-unknown");
    let mut events = hub.greet().await;

    let refused = rewind(&hub, "u2", RewindMode::Conversation)
        .await
        .expect_err("unconfirmed");

    assert_eq!(refused.reason(), Some("unanswered"), "{refused:?}");
    assert_eq!(replaced(&mut events), 1);
}

#[tokio::test]
async fn a_rewind_whose_answer_is_lost_reads_as_done() {
    let (fake, hub) = chat(two_turns()).await;
    fake.never_answer("agentSession.rewind");
    let mut events = hub.greet().await;
    let asked = tokio::spawn({
        let hub = Arc::clone(&hub);
        async move { rewind(&hub, "u2", RewindMode::Conversation).await }
    });
    until(|| !fake.requests("agentSession.rewind").is_empty()).await;
    fake.drop_connections();

    let refused = tokio::time::timeout(Duration::from_secs(5), asked)
        .await
        .expect("answered in time")
        .unwrap()
        .expect_err("lost");

    assert_eq!(refused.reason(), Some("unanswered"), "{refused:?}");
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
}

#[tokio::test]
async fn files_orca_could_not_put_back_are_said_after_the_cut() {
    let (fake, hub) = chat(two_turns()).await;
    fake.keep_files();
    let mut events = hub.greet().await;

    let refused = rewind(&hub, "u2", RewindMode::Both)
        .await
        .expect_err("the files stayed");

    assert_eq!(refused.reason(), Some("unanswered"), "{refused:?}");
    assert!(refused.message.contains("files"), "{refused:?}");
    assert_eq!(replaced(&mut events), 1);
    assert_eq!(read(&opened(&hub).await), pairs(FIRST_TURN));
}

/// Sends a suggestion and waits for the hub to hold it.
async fn suggest(fake: &FakeOrca, hub: &Hub) {
    fake.send_fields(
        &session_id(),
        json!({"promptSuggestion": {"id": "s", "text": "Ship it"}}),
    );
    eventually(
        async || opened(hub).await.prompt_suggestions,
        |suggestions| !suggestions.is_empty(),
    )
    .await;
}

#[tokio::test]
async fn a_cut_turn_takes_its_suggestion_with_it() {
    let mut cleared = two_turns();
    cleared.insert(3, clear());
    for journal in [two_turns(), cleared] {
        let (fake, hub) = chat(journal).await;
        let mut events = hub.greet().await;
        suggest(&fake, &hub).await;
        assert_eq!(opened(&hub).await.prompt_suggestions.len(), 1);

        rewind(&hub, "u2", RewindMode::Conversation).await.unwrap();

        heard(
            &mut events,
            |event| matches!(event, Event::SessionPromptSuggestionsUpdate(update) if update.suggestions.is_empty()),
        )
        .await;
        assert_eq!(opened(&hub).await.prompt_suggestions, Vec::new());
    }
}

#[tokio::test]
async fn a_reset_that_cuts_nothing_keeps_the_suggestion() {
    let (fake, hub) = chat(two_turns()).await;
    suggest(&fake, &hub).await;
    let mut events = hub.greet().await;
    fake.new_epoch(&session_id());
    fake.drop_connections();
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;

    assert_eq!(opened(&hub).await.prompt_suggestions.len(), 1);
}

#[tokio::test]
async fn a_cut_turn_takes_its_context_reading_with_it() {
    let measured = |id: &str, used: u64, at: u64| {
        let mut item = turn(id, "completed");
        item["body"]["contextUsage"] = json!({"used": {"kind": "report", "usedTokens": used,
            "windowTokens": 200_000, "capturedAt": at}});
        item
    };
    for behind_clear in [false, true] {
        let mut journal = vec![
            message("u1", "user", "First"),
            measured("t1", 1000, 10),
            message("a1", "assistant", "One"),
            message("u2", "user", "Second"),
            measured("t2", 9000, 20),
        ];
        if behind_clear {
            journal.insert(0, clear());
        }
        let (fake, hub) = chat(journal).await;
        assert_eq!(rows(&hub).await[0].uniji.usage.as_ref().unwrap().used, 9000);
        let mut answer = rewindable();
        answer["contextUsage"] = json!({"current": {"used": {"kind": "report",
            "usedTokens": 1000, "windowTokens": 200_000, "capturedAt": 10}},
            "contextFloor": {"epoch": "epoch-1", "sequence": u64::from(behind_clear)}});
        fake.options(&session_id(), answer);

        rewind(&hub, "u2", RewindMode::Conversation).await.unwrap();

        let used = rows(&hub).await[0].uniji.usage.as_ref().unwrap().used;
        assert_eq!(used, 1000, "behind a clear: {behind_clear}");
    }
}

#[tokio::test]
async fn a_cut_turns_links_do_not_come_back() {
    let fake = FakeOrca::start().await;
    let workspace = recording()["sessionFrames"][2]["sessions"][0]["workspaceId"].clone();
    fake.workspaces(vec![json!({"worktreeId": workspace, "path": "/w"})]);
    fake.host_file("/w/a.md", b"# a");
    fake.host_file("/w/b.md", b"# b");
    fake.journal(&session_id(), Vec::new());
    fake.options(&session_id(), rewindable());
    let hub = connected(&fake).await;
    opened(&hub).await;
    for (n, file) in [(1, "a.md"), (2, "b.md")] {
        let turn_id = format!("t{n}");
        for item in [
            message(&format!("u{n}"), "user", "Look"),
            turn(&turn_id, "running"),
            message(&format!("a{n}"), "assistant", &format!("See `/w/{file}`")),
            turn(&turn_id, "completed"),
        ] {
            fake.write(&session_id(), vec![item]);
        }
    }
    let links = eventually(async || linked(&hub).await, |links| links.len() == 2).await;
    assert_eq!(links, ["uniji://file/w/a.md", "uniji://file/w/b.md"]);

    rewind(&hub, "u2", RewindMode::Conversation).await.unwrap();

    assert_eq!(linked(&hub).await, ["uniji://file/w/a.md"]);
}

async fn linked(hub: &Hub) -> Vec<String> {
    bodies(&opened(hub).await)
        .iter()
        .filter_map(|body| body["_meta"]["sh.uniji/message"]["links"][0]["uri"].as_str())
        .map(ToString::to_string)
        .collect()
}
