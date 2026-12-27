//! Close, archive, rename, fork, delete, rewind and a model pick on the gateway's socket, which serves them as
//! `session.detach` and `session.mutate`.

use crate::common;

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{
    ArchiveSessionRequest, DeleteSessionRequest, ForkSessionRequest, RewindMode, RewindRequest,
    SessionState, SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_protocol::session_options::{
    SessionConfigKind, SessionConfigOption, SessionConfigOptionValue,
    SetSessionConfigOptionRequest, SetSessionConfigOptionRequestExt,
};
use uniji_server::backend::{Emitted, Withdrawal};

use common::{
    TAPE, answer_turn, cancel_params, connected_to, event_frame, methods, opened, prompt, runtime,
    seen, sent, session, spawn_prompt, until, user_messages,
};

const GENERATION: u64 = 7;
const REVISION: u64 = 4;
const SUBSCRIPTION: &str = "sub-1";
/// The resumed prompt's stored row in the recorded tape.
const FIRST_ROW: u64 = 2231;

fn relayed_tape() -> String {
    common::relayed(TAPE, GENERATION)
        .lines()
        .map(|line| {
            let mut line: Value = serde_json::from_str(line).expect("tape line");
            if line["frame"]["result"].get("messages").is_some() {
                line["frame"]["result"]["revision"] = json!(REVISION);
                line["frame"]["result"]["subscription_id"] = json!(SUBSCRIPTION);
            }
            line.to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn unknown_method(method: &str) -> Value {
    json!({
        "code": -32601,
        "message": format!("unknown method: {method} — not available on this Hermes backend"),
        "data": {"reason": "unknown_method"},
    })
}

fn moved(reason: &str, revision: u64, generation: u64) -> Value {
    json!({
        "code": 4001,
        "message": reason,
        "data": {"reason": reason, "revision": revision, "execution_generation": generation},
    })
}

fn not_found() -> Value {
    json!({"code": 4001, "message": "not_found", "data": {"reason": "not_found"}})
}

fn without_request_id(mut params: Value) -> Value {
    let id = params
        .as_object_mut()
        .expect("params")
        .remove("request_id")
        .expect("a request_id");
    assert!(id.as_str().is_some_and(|id| !id.is_empty()), "{id}");
    params
}

/// The `session.mutate` calls sent, without their request ids.
fn mutations(fake: &FakeHermes) -> Vec<Value> {
    sent(fake, "session.mutate")
        .into_iter()
        .map(without_request_id)
        .collect()
}

fn assert_detached_then_mutated(fake: &FakeHermes) {
    let order = methods(fake);
    let detached = order.iter().position(|method| method == "session.detach");
    let mutated = order.iter().position(|method| method == "session.mutate");
    assert!(detached.is_some() && detached < mutated, "{order:?}");
}

fn deleted_receipt(ids: &[String]) -> Value {
    json!({"session_id": runtime(), "operation": "delete", "revision": REVISION + 1,
           "deleted_ids": ids})
}

async fn relayed() -> (FakeHermes, Arc<Hub>) {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    opened(&hub).await;
    (fake, hub)
}

async fn rewound_to_the_first_prompt(hub: &Hub) {
    let entries = opened(hub).await.transcript;
    let first = user_messages(&entries)[0];
    let uniji_protocol::entry::EntryBody::UserMessage(message) = &first.body else {
        unreachable!()
    };
    hub.rewind(RewindRequest {
        session_id: session(),
        message_id: message.message_id.to_string(),
        mode: RewindMode::Conversation,
    })
    .await
    .expect("rewound");
}

fn rewound(revision: u64, generation: u64) -> Value {
    json!({
        "session_id": runtime(), "operation": "rewind", "revision": revision,
        "execution_generation": generation, "rewound_count": 2,
    })
}

#[tokio::test]
async fn a_relayed_rewind_is_a_rewind_mutation_then_a_plain_submit() {
    let (fake, hub) = relayed().await;
    rewound_to_the_first_prompt(&hub).await;
    fake.answer_next("session.mutate", Ok(rewound(REVISION + 1, GENERATION + 1)));
    answer_turn(&fake, json!({"status": "streaming"}));

    prompt(&hub, "again").await;

    let mutations = sent(&fake, "session.mutate");
    assert_eq!(
        mutations
            .into_iter()
            .map(without_request_id)
            .collect::<Vec<_>>(),
        vec![json!({
            "session_id": runtime(),
            "expected_revision": REVISION,
            "expected_generation": GENERATION,
            "operation": "rewind",
            "payload": {"target_message_id": FIRST_ROW},
        })]
    );
    let submit = sent(&fake, "prompt.submit").pop().expect("a submit");
    assert_eq!(submit["text"], "again");
    for key in [
        "truncate_before_row_id",
        "confirm_truncate",
        "confirm_empty_truncate",
        "confirm_deep_truncate",
    ] {
        assert_eq!(submit.get(key), None, "{key} in {submit}");
    }
    let order = methods(&fake);
    let mutated = order.iter().position(|method| method == "session.mutate");
    let submitted = order.iter().rposition(|method| method == "prompt.submit");
    assert!(mutated < submitted, "{order:?}");
}

#[tokio::test]
async fn a_relayed_rewind_refused_for_a_moved_fence_is_sent_again_at_the_named_one() {
    for reason in ["revision_conflict", "stale_generation"] {
        let (fake, hub) = relayed().await;
        rewound_to_the_first_prompt(&hub).await;
        fake.answer_next_error("session.mutate", moved(reason, 9, 11));
        fake.answer_next("session.mutate", Ok(rewound(10, 12)));
        answer_turn(&fake, json!({"status": "streaming"}));

        prompt(&hub, "again").await;

        let mutations = sent(&fake, "session.mutate");
        assert_eq!(mutations.len(), 2, "{reason}");
        assert_eq!(mutations[1]["expected_revision"], 9, "{reason}");
        assert_eq!(mutations[1]["expected_generation"], 11, "{reason}");
        assert_ne!(mutations[0]["request_id"], mutations[1]["request_id"]);
    }
}

#[tokio::test]
async fn a_relayed_rewind_hermes_refuses_fails_the_prompt_and_sends_nothing_more() {
    let (fake, hub) = relayed().await;
    rewound_to_the_first_prompt(&hub).await;
    fake.answer_next_error(
        "session.mutate",
        json!({"code": 4001, "message": "invalid_params", "data": {
            "reason": "invalid_params", "field": "target_message_id",
            "detail": "target user message is no longer in session history",
        }}),
    );

    let error = hub
        .prompt(PromptRequest::text(session(), "again"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(
        error,
        RpcError::no_fork_point("target user message is no longer in session history", None)
    );
    assert!(
        sent(&fake, "prompt.submit")
            .iter()
            .all(|submit| submit["text"] != "again")
    );
}

fn session_busy() -> Value {
    json!({"code": 4001, "message": "session_busy", "data": {"reason": "session_busy"}})
}

fn submitted_again(fake: &FakeHermes) -> bool {
    sent(fake, "prompt.submit")
        .iter()
        .any(|submit| submit["text"] == "again")
}

/// Waits until every frame pushed so far is folded; a repeated usage reading is not announced, so
/// each call names a `seq` of its own.
async fn heard(fake: &FakeHermes, events: &mut broadcast::Receiver<Emitted>, seq: u64) {
    let usage = json!({"usage": {"context_used": 10 + seq, "context_max": 1000}});
    fake.push(event_frame("session.usage", &usage, seq));
    until(events, |event| {
        matches!(event, Event::SessionUsageChanged(_)).then_some(())
    })
    .await;
}

/// A prompt "again" whose rewind Hermes takes and never answers, failed at the translator's deadline.
async fn prompt_whose_rewind_reply_is_lost(fake: &FakeHermes, hub: &Arc<Hub>) -> RpcError {
    let mut events = hub.events();
    fake.answer_next("session.mutate", Ok(rewound(REVISION + 1, GENERATION + 1)));
    fake.delay("session.mutate");
    let prompting = spawn_prompt(hub, "again", Withdrawal::never());
    seen(fake, "session.mutate", 1).await;
    for step in 0..7 {
        tokio::time::pause();
        tokio::time::advance(Duration::from_secs(10)).await;
        tokio::time::resume();
        // A frame heard at each step keeps the socket from being given up as silent.
        heard(fake, &mut events, step).await;
    }
    let error = prompting.await.expect("joined").expect_err("no reply");
    fake.release("session.mutate");
    error
}

#[tokio::test]
async fn a_cancel_while_the_rewind_is_unanswered_withdraws_the_prompt() {
    let (fake, hub) = relayed().await;
    rewound_to_the_first_prompt(&hub).await;
    fake.answer_next("session.mutate", Ok(rewound(REVISION + 1, GENERATION + 1)));
    fake.delay("session.mutate");
    let prompting = spawn_prompt(&hub, "again", Withdrawal::never());
    seen(&fake, "session.mutate", 1).await;

    let cancelled = hub.cancel(cancel_params()).await;
    fake.release("session.mutate");
    let answered = prompting.await.expect("joined");

    cancelled.expect("the cancel finds the prompt");
    assert_eq!(
        answered.expect_err("withdrawn").code,
        error_code::REQUEST_CANCELLED
    );
    assert!(!submitted_again(&fake));
    assert_eq!(sent(&fake, "session.interrupt").len(), 0);
    assert_ne!(opened(&hub).await.state, SessionState::Running);
}

#[tokio::test]
async fn a_rewind_whose_reply_was_lost_is_sent_again_under_its_request_id() {
    let (fake, hub) = relayed().await;
    rewound_to_the_first_prompt(&hub).await;
    prompt_whose_rewind_reply_is_lost(&fake, &hub).await;
    let mut events = hub.events();
    fake.push(event_frame(
        "session.info",
        &json!({"revision": REVISION + 1, "execution_generation": GENERATION + 1}),
        100,
    ));
    heard(&fake, &mut events, 101).await;
    fake.answer_next("session.mutate", Ok(rewound(REVISION + 1, GENERATION + 1)));
    answer_turn(&fake, json!({"status": "streaming"}));

    prompt(&hub, "again").await;

    let mutations = sent(&fake, "session.mutate");
    assert_eq!(mutations.len(), 2);
    assert_eq!(mutations[0], mutations[1]);
    assert!(submitted_again(&fake));
}

#[tokio::test]
async fn a_rewind_refused_by_name_is_sent_again_under_a_fresh_request_id() {
    let (fake, hub) = relayed().await;
    rewound_to_the_first_prompt(&hub).await;
    prompt_whose_rewind_reply_is_lost(&fake, &hub).await;
    fake.answer_next_error("session.mutate", session_busy());
    hub.prompt(PromptRequest::text(session(), "again"), Withdrawal::never())
        .await
        .expect_err("refused");
    fake.answer_next("session.mutate", Ok(rewound(REVISION + 1, GENERATION + 1)));
    answer_turn(&fake, json!({"status": "streaming"}));

    prompt(&hub, "again").await;

    let ids: Vec<Value> = sent(&fake, "session.mutate")
        .into_iter()
        .map(|mutation| mutation["request_id"].clone())
        .collect();
    assert_eq!(ids.len(), 3);
    assert_eq!(ids[0], ids[1]);
    assert_ne!(ids[1], ids[2]);
}

#[tokio::test]
async fn a_rewind_that_fails_leaves_the_session_not_running() {
    let (fake, hub) = relayed().await;
    rewound_to_the_first_prompt(&hub).await;
    fake.answer_next_error("session.mutate", session_busy());

    hub.prompt(PromptRequest::text(session(), "again"), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_ne!(opened(&hub).await.state, SessionState::Running);
    let refused = hub.cancel(cancel_params()).await.expect_err("no turn");
    assert_eq!(refused.code, error_code::NO_TURN_RUNNING);
}

#[tokio::test]
async fn a_rewind_refused_for_another_clients_turn_leaves_that_turn_running() {
    let theirs = json!({"id": 9000, "role": "user", "content": "theirs"});
    for (case, stored) in [
        ("prompt read", vec![theirs]),
        ("prompt not read", Vec::new()),
    ] {
        let (fake, hub) = relayed().await;
        rewound_to_the_first_prompt(&hub).await;
        fake.store(stored);
        fake.answer_next_error("session.mutate", session_busy());
        fake.delay("session.mutate");
        let prompting = spawn_prompt(&hub, "again", Withdrawal::never());
        seen(&fake, "session.mutate", 1).await;
        let mut events = hub.events();
        fake.push(event_frame("message.start", &json!({}), 100));
        heard(&fake, &mut events, 101).await;

        fake.release("session.mutate");
        prompting.await.expect("joined").expect_err("refused");

        assert_eq!(opened(&hub).await.state, SessionState::Running, "{case}");
    }
}

#[tokio::test]
async fn deleting_a_relayed_session_detaches_it_then_deletes_it_by_mutation() {
    let (fake, hub) = relayed().await;
    fake.answer_next(
        "session.detach",
        Ok(json!({"session_id": runtime(), "subscription_id": SUBSCRIPTION, "detached": true})),
    );
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "delete", "revision": REVISION + 1,
                  "deleted_ids": [session()]}),
        ),
    );
    let mut events = hub.events();

    hub.delete(DeleteSessionRequest::new(session()))
        .await
        .expect("deleted");

    assert_eq!(
        sent(&fake, "session.detach"),
        vec![json!({"session_id": runtime(), "subscription_id": SUBSCRIPTION})]
    );
    assert_eq!(
        mutations(&fake),
        vec![json!({
            "session_id": runtime(),
            "expected_revision": REVISION,
            "expected_generation": GENERATION,
            "operation": "delete",
            "payload": {},
        })]
    );
    assert_eq!(sent(&fake, "session.delete").len(), 0);
    assert_eq!(sent(&fake, "session.close").len(), 0);
    assert_detached_then_mutated(&fake);
    let deleted = common::until(&mut events, |event| match event {
        Event::SessionDeleted(deleted) => Some(deleted.session_id.clone()),
        _ => None,
    })
    .await;
    assert_eq!(deleted, session());
}

#[tokio::test]
async fn deleting_a_relayed_session_not_held_resumes_it_for_its_fences() {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    fake.answer_next_error("session.delete", unknown_method("session.delete"));
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "delete", "revision": REVISION + 1,
                  "deleted_ids": [session()]}),
        ),
    );

    hub.delete(DeleteSessionRequest::new(session()))
        .await
        .expect("deleted");

    let mutations = sent(&fake, "session.mutate");
    assert_eq!(mutations.len(), 1, "{:?}", methods(&fake));
    assert_eq!(mutations[0]["operation"], "delete");
    assert_eq!(mutations[0]["expected_revision"], REVISION);
}

fn archived_receipt(session_id: &str, revision: u64, archived: bool) -> Value {
    json!({"session_id": session_id, "operation": "archive", "revision": revision,
           "execution_generation": GENERATION, "archived": archived})
}

#[tokio::test]
async fn archiving_a_relayed_session_archives_it_by_mutation_then_detaches_it() {
    let (fake, hub) = relayed().await;
    fake.answer_next(
        "session.mutate",
        Ok(archived_receipt(&runtime(), REVISION + 1, true)),
    );
    fake.answer_next(
        "session.detach",
        Ok(json!({"session_id": runtime(), "subscription_id": SUBSCRIPTION, "detached": true})),
    );
    let mut events = hub.events();

    hub.archive(ArchiveSessionRequest::new(session()))
        .await
        .expect("archived");

    assert_eq!(
        mutations(&fake),
        vec![json!({
            "session_id": runtime(),
            "expected_revision": REVISION,
            "expected_generation": GENERATION,
            "operation": "archive",
            "payload": {"archived": true},
        })]
    );
    assert_eq!(sent(&fake, "session.archive").len(), 0);
    assert_eq!(sent(&fake, "session.close").len(), 0);
    assert_eq!(
        sent(&fake, "session.detach"),
        vec![json!({"session_id": runtime(), "subscription_id": SUBSCRIPTION})]
    );
    let order = methods(&fake);
    let mutated = order.iter().position(|method| method == "session.mutate");
    let detached = order.iter().position(|method| method == "session.detach");
    assert!(mutated.is_some() && mutated < detached, "{order:?}");
    let archived = common::until(&mut events, |event| match event {
        Event::SessionChanged(changed) => Some(changed.session.clone()),
        _ => None,
    })
    .await;
    assert_eq!(archived.archived, Some(true));
}

#[tokio::test]
async fn archiving_a_relayed_session_not_held_mutates_its_stored_row_at_the_named_revision() {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    fake.answer_next_error("session.archive", unknown_method("session.archive"));
    fake.answer_next_error("session.mutate", moved("revision_conflict", 9, 0));
    fake.answer_next("session.mutate", Ok(archived_receipt(&session(), 10, true)));

    hub.archive(ArchiveSessionRequest::new(session()))
        .await
        .expect("archived");

    let mutations: Vec<Value> = sent(&fake, "session.mutate")
        .into_iter()
        .map(without_request_id)
        .collect();
    assert_eq!(
        mutations,
        vec![
            json!({
                "session_id": session(),
                "expected_revision": 0,
                "operation": "archive",
                "payload": {"archived": true},
            }),
            json!({
                "session_id": session(),
                "expected_revision": 9,
                "expected_generation": 0,
                "operation": "archive",
                "payload": {"archived": true},
            }),
        ]
    );
    assert_eq!(
        sent(&fake, "session.resume").len(),
        0,
        "{:?}",
        methods(&fake)
    );
}

#[tokio::test]
async fn unarchiving_on_the_gateways_socket_clears_the_flag_by_mutation() {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    fake.answer_next_error("session.archive", unknown_method("session.archive"));
    fake.answer_next("session.mutate", Ok(archived_receipt(&session(), 1, false)));

    hub.unarchive(UnarchiveSessionRequest::new(session()))
        .await
        .expect("unarchived");

    assert_eq!(
        mutations(&fake),
        vec![json!({
            "session_id": session(),
            "expected_revision": 0,
            "operation": "archive",
            "payload": {"archived": false},
        })]
    );
}

#[tokio::test]
async fn an_archive_the_gateway_refuses_fails_with_its_reason() {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    fake.answer_next_error("session.archive", unknown_method("session.archive"));
    fake.answer_next_error("session.mutate", not_found());

    let error = hub
        .archive(ArchiveSessionRequest::new(session()))
        .await
        .expect_err("refused");

    assert_eq!(error, RpcError::unknown_session(&session()));
}

#[tokio::test]
async fn a_relayed_session_created_in_another_directory_is_detached() {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    fake.answer_next(
        "session.create",
        Ok(json!({
            "session_id": "d4a7f00d", "stored_session_id": "d4a7f00d", "message_count": 0,
            "messages": [], "info": {"cwd": "/Users/demo/project"}, "revision": 0,
            "execution_generation": 0, "subscription_id": SUBSCRIPTION,
        })),
    );

    hub.new_session(uniji_protocol::session::NewSessionRequest {
        cwd: Some("/tmp/missing".into()),
        ..Default::default()
    })
    .await
    .expect_err("refused");

    assert_eq!(
        sent(&fake, "session.detach"),
        vec![json!({"session_id": "d4a7f00d", "subscription_id": SUBSCRIPTION})]
    );
    assert_eq!(sent(&fake, "session.close").len(), 0);
}

#[tokio::test]
async fn deleting_a_relayed_session_mid_turn_waits_for_the_interrupted_turn_to_end() {
    let (fake, hub) = common::interruptible(&relayed_tape()).await;
    let mut events = hub.events();
    prompt(&hub, "run a shell call").await;
    common::until_tool_call(&mut events).await;
    fake.answer_next("session.mutate", Ok(deleted_receipt(&[session()])));
    let started = std::time::Instant::now();

    hub.delete(DeleteSessionRequest::new(session()))
        .await
        .expect("deleted");

    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    let order = methods(&fake);
    let interrupted = order
        .iter()
        .position(|method| method == "session.interrupt");
    assert!(interrupted.is_some(), "{order:?}");
    assert!(
        interrupted < order.iter().position(|method| method == "session.detach"),
        "{order:?}"
    );
    assert_detached_then_mutated(&fake);
}

#[tokio::test]
async fn deleting_a_relayed_session_hermes_no_longer_has_answers_and_forgets_it() {
    let (fake, hub) = connected_to(&relayed_tape()).await;
    hub.list_sessions(uniji_protocol::session::ListSessionsRequest::default())
        .await
        .expect("listed");
    fake.answer_next_error("session.delete", unknown_method("session.delete"));
    fake.answer_next_error(
        "session.resume",
        json!({"code": 4001, "message": "not_found", "data": {"reason": "not_found"}}),
    );
    let mut events = hub.events();

    hub.delete(DeleteSessionRequest::new(session()))
        .await
        .expect("answered");

    let deleted = common::until(&mut events, |event| match event {
        Event::SessionDeleted(deleted) => Some(deleted.session_id.clone()),
        _ => None,
    })
    .await;
    assert_eq!(deleted, session());
    assert_eq!(sent(&fake, "session.mutate").len(), 0);
}

#[tokio::test]
async fn every_session_a_relayed_delete_took_is_forgotten() {
    let (fake, hub) = relayed().await;
    let descendant = "20261210_090000_child1".to_string();
    fake.answer_next(
        "session.mutate",
        Ok(deleted_receipt(&[session(), descendant.clone()])),
    );
    let mut events = hub.events();

    hub.delete(DeleteSessionRequest::new(session()))
        .await
        .expect("deleted");

    let mut deleted = Vec::new();
    while deleted.len() < 2 {
        deleted.push(
            common::until(&mut events, |event| match event {
                Event::SessionDeleted(deleted) => Some(deleted.session_id.clone()),
                _ => None,
            })
            .await,
        );
    }
    deleted.sort();
    let mut expected = vec![session(), descendant];
    expected.sort();
    assert_eq!(deleted, expected);
}

#[tokio::test]
async fn renaming_a_relayed_session_renames_it_by_mutation() {
    let (fake, hub) = relayed().await;
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "rename", "revision": REVISION + 1,
                  "execution_generation": GENERATION, "title": "Parser"}),
        ),
    );
    let mut events = hub.events();

    hub.rename(SetSessionTitleRequest::new(session(), "  Parser \n"))
        .await
        .expect("renamed");

    assert_eq!(
        mutations(&fake),
        vec![json!({
            "session_id": runtime(),
            "expected_revision": REVISION,
            "expected_generation": GENERATION,
            "operation": "rename",
            "payload": {"title": "Parser"},
        })]
    );
    assert_eq!(sent(&fake, "session.title").len(), 0);
    let title = common::until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.title == "Parser" => {
            Some(changed.session.title.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(title, "Parser");
}

const FORK_RUNTIME: &str = "f0f0f0f0";
const FORK: &str = "20260101_080000_d15801";

fn answer_relayed_branch(fake: &FakeHermes) {
    fake.answer_next_error(
        "session.branch_stored",
        unknown_method("session.branch_stored"),
    );
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "branch", "revision": REVISION + 1,
                  "execution_generation": GENERATION, "branched_session_id": FORK,
                  "copied_messages": 4}),
        ),
    );
    fake.answer_next(
        "session.resume",
        Ok(
            json!({"session_id": FORK_RUNTIME, "running": false, "messages": [],
                  "revision": 0, "execution_generation": 0, "subscription_id": "sub-fork"}),
        ),
    );
}

#[tokio::test]
async fn forking_a_relayed_session_branches_it_by_mutation() {
    let (fake, hub) = relayed().await;
    answer_relayed_branch(&fake);

    let forked = hub
        .fork(ForkSessionRequest::new(session()))
        .await
        .expect("forked");

    assert_eq!(forked["sessionId"], FORK);
    assert_eq!(
        mutations(&fake),
        vec![json!({
            "session_id": runtime(),
            "expected_revision": REVISION,
            "expected_generation": GENERATION,
            "operation": "branch",
            "payload": {},
        })]
    );
}

#[tokio::test]
async fn a_relayed_fork_into_another_directory_moves_the_branch_there() {
    let cwd = std::env::temp_dir().join("uniji-hermes-relayed-fork");
    std::fs::create_dir_all(&cwd).expect("a directory");
    let (fake, hub) = relayed().await;
    answer_relayed_branch(&fake);
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": FORK_RUNTIME, "operation": "workspace", "revision": 1,
                  "execution_generation": 0, "cwd": cwd}),
        ),
    );

    let mut fork = ForkSessionRequest::new(session());
    fork.cwd = Some(cwd.to_string_lossy().into_owned());
    hub.fork(fork).await.expect("forked");

    let listed = common::listed(&hub).await;
    let forked = listed
        .iter()
        .find(|session| session.id == FORK)
        .expect("the fork is listed");
    assert_eq!(forked.cwd.as_deref(), Some(cwd.as_path()));

    let mutations = sent(&fake, "session.mutate");
    assert_eq!(mutations.len(), 2, "{mutations:?}");
    assert_eq!(
        without_request_id(mutations[1].clone()),
        json!({
            "session_id": FORK_RUNTIME,
            "expected_revision": 0,
            "expected_generation": 0,
            "operation": "workspace",
            "payload": {"cwd": mutations[1]["payload"]["cwd"]},
        })
    );
    assert!(
        mutations[1]["payload"]["cwd"]
            .as_str()
            .is_some_and(|sent| sent.ends_with("uniji-hermes-relayed-fork")),
        "{mutations:?}"
    );
}

#[tokio::test]
async fn a_relayed_rename_reports_the_title_hermes_stored() {
    let (fake, hub) = relayed().await;
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "rename", "revision": REVISION + 1,
                  "execution_generation": GENERATION, "title": "Parser notes"}),
        ),
    );
    let mut events = hub.events();

    let renamed = hub
        .rename(SetSessionTitleRequest::new(
            session(),
            "Parser \u{200b} notes",
        ))
        .await
        .expect("renamed");

    assert!(renamed.to_string().contains("Parser notes"), "{renamed}");
    let title = common::until(&mut events, |event| match event {
        Event::SessionChanged(changed) if changed.session.id == session() => {
            Some(changed.session.title.clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(title, "Parser notes");
}

#[tokio::test]
async fn a_title_past_hermes_limit_is_refused_and_not_sent() {
    let (fake, hub) = relayed().await;

    let error = hub
        .rename(SetSessionTitleRequest::new(session(), "x".repeat(101)))
        .await
        .expect_err("refused");

    assert_eq!(error, RpcError::title_too_long(100));
    assert_eq!(sent(&fake, "session.mutate").len(), 0);
}

#[tokio::test]
async fn a_relayed_fork_into_a_directory_hermes_refuses_leaves_no_session_and_publishes_nothing() {
    let cwd = std::env::temp_dir().join("uniji-hermes-relayed-fork-refused");
    std::fs::create_dir_all(&cwd).expect("a directory");
    let (fake, hub) = relayed().await;
    answer_relayed_branch(&fake);
    fake.answer_next_error(
        "session.mutate",
        json!({"code": 4001, "message": "invalid_params", "data": {"reason": "invalid_params"}}),
    );
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": FORK_RUNTIME, "operation": "delete", "revision": 1,
                  "deleted_ids": [FORK]}),
        ),
    );
    let mut events = hub.events();

    let mut fork = ForkSessionRequest::new(session());
    fork.cwd = Some(cwd.to_string_lossy().into_owned());
    let error = hub.fork(fork).await.expect_err("refused");

    assert_eq!(
        error.data.as_ref().map(|data| data["reason"].clone()),
        Some(json!("cwdUnavailable"))
    );
    let operations: Vec<Value> = sent(&fake, "session.mutate")
        .iter()
        .map(|mutation| mutation["operation"].clone())
        .collect();
    assert_eq!(
        operations,
        [json!("branch"), json!("workspace"), json!("delete")]
    );
    while let Ok((event, _)) = events.try_recv() {
        let mentions_fork = match &event {
            Event::SessionDeleted(deleted) => deleted.session_id == FORK,
            Event::SessionChanged(changed) => changed.session.id == FORK,
            _ => false,
        };
        assert!(!mentions_fork, "{event:?}");
    }
    let listed = common::listed(&hub).await;
    assert!(listed.iter().all(|session| session.id != FORK));
}

#[tokio::test]
async fn a_relayed_fork_hermes_cannot_move_or_delete_names_the_branch_it_leaves() {
    let cwd = std::env::temp_dir().join("uniji-hermes-relayed-fork-left");
    std::fs::create_dir_all(&cwd).expect("a directory");
    let (fake, hub) = relayed().await;
    answer_relayed_branch(&fake);
    fake.answer_next_error(
        "session.mutate",
        json!({"code": 4001, "message": "invalid_params", "data": {"reason": "invalid_params"}}),
    );
    fake.answer_next("session.mutate", Err((5000, "the store is locked")));

    let mut fork = ForkSessionRequest::new(session());
    fork.cwd = Some(cwd.to_string_lossy().into_owned());
    let error = hub.fork(fork).await.expect_err("refused");

    assert_eq!(
        error.data.as_ref().map(|data| data["reason"].clone()),
        Some(json!("cwdUnavailable"))
    );
    assert!(
        error
            .message
            .contains(&format!("the fork {FORK} it made is left behind")),
        "{error:?}"
    );
}

fn picked_sonnet() -> SetSessionConfigOptionRequest {
    SetSessionConfigOptionRequest::new(
        session(),
        "model",
        SessionConfigOptionValue::Id {
            value: "anthropic:claude-sonnet-5".into(),
        },
    )
}

fn model_of(options: &[SessionConfigOption]) -> String {
    let model = options
        .iter()
        .find(|option| &*option.config_id.0 == "model")
        .expect("the model");
    let SessionConfigKind::Select(select) = &model.kind else {
        panic!("a select")
    };
    select.current_value.0.to_string()
}

#[tokio::test]
async fn a_relayed_model_pick_is_a_model_mutation() {
    let (fake, hub) = relayed().await;
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "model", "model": "claude-sonnet-5",
                  "revision": REVISION + 1, "execution_generation": GENERATION + 1}),
        ),
    );

    hub.set_config_option(picked_sonnet()).await.expect("set");

    assert_eq!(
        mutations(&fake),
        [json!({
            "session_id": runtime(), "operation": "model",
            "payload": {"model": "claude-sonnet-5", "provider": "anthropic"},
            "expected_revision": REVISION, "expected_generation": GENERATION,
        })]
    );
    assert_eq!(sent(&fake, "config.set"), Vec::<Value>::new());
    assert_eq!(
        model_of(&opened(&hub).await.config_options),
        "anthropic:claude-sonnet-5"
    );
}

#[tokio::test]
async fn a_relayed_model_hermes_wants_confirmed_or_cannot_run_changes_nothing() {
    let (fake, hub) = relayed().await;
    let before = model_of(&opened(&hub).await.config_options);
    fake.answer_next(
        "session.mutate",
        Ok(json!({"session_id": runtime(), "operation": "model",
                  "status": "confirmation_required",
                  "confirm": "token", "confirm_message": "claude-sonnet-5 costs more"})),
    );
    let guarded = hub
        .set_config_option(picked_sonnet())
        .await
        .expect_err("refused");
    fake.answer_next_error(
        "session.mutate",
        json!({"code": 4001, "message": "provider_reauth_required", "data": {
            "reason": "provider_reauth_required", "field": "anthropic",
            "detail": "sign in to Anthropic again",
        }}),
    );
    let signed_out = hub
        .set_config_option(picked_sonnet())
        .await
        .expect_err("refused");

    assert_eq!(guarded.reason(), Some("optionRefused"));
    assert!(guarded.message.contains("costs more"), "{guarded:?}");
    assert_eq!(signed_out.reason(), Some("optionRefused"));
    assert!(signed_out.message.contains("sign in"), "{signed_out:?}");
    assert_eq!(model_of(&opened(&hub).await.config_options), before);
}

#[tokio::test]
async fn a_confirmed_relayed_model_pick_sends_back_the_token_hermes_gave() {
    let (fake, hub) = relayed().await;
    fake.answer_next(
        "session.mutate",
        Ok(json!({"session_id": runtime(), "operation": "model",
                  "status": "confirmation_required", "confirm": "token",
                  "confirm_message": "!!! LARGE CONTEXT MODEL SWITCH !!!\n\nThis session is long."})),
    );
    let held = hub
        .set_config_option(picked_sonnet())
        .await
        .expect_err("held");
    assert_eq!(
        held.data,
        Some(
            json!({"reason": "optionRefused", "detail": "This session is long.", "confirm": "token"})
        )
    );
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "model", "model": "claude-sonnet-5",
                  "revision": REVISION + 1, "execution_generation": GENERATION}),
        ),
    );

    hub.set_config_option(picked_sonnet().with_confirm(Some("token".into())))
        .await
        .expect("set");

    assert_eq!(
        sent(&fake, "session.mutate")
            .iter()
            .map(|sent| sent["payload"].clone())
            .collect::<Vec<_>>(),
        [
            json!({"model": "claude-sonnet-5", "provider": "anthropic"}),
            json!({"model": "claude-sonnet-5", "provider": "anthropic", "confirm": "token"}),
        ]
    );
    assert_eq!(
        model_of(&opened(&hub).await.config_options),
        "anthropic:claude-sonnet-5"
    );
}

#[tokio::test]
async fn a_model_pick_on_a_runtime_gone_resumes_the_session_and_is_sent_again() {
    let (fake, hub) = relayed().await;
    let resumes = sent(&fake, "session.resume").len();
    fake.answer_next_error("session.mutate", not_found());
    fake.answer_next(
        "session.mutate",
        Ok(
            json!({"session_id": runtime(), "operation": "model", "model": "claude-sonnet-5",
                  "revision": REVISION + 1, "execution_generation": GENERATION}),
        ),
    );

    hub.set_config_option(picked_sonnet()).await.expect("set");

    assert_eq!(sent(&fake, "session.resume").len(), resumes + 1);
    assert_eq!(sent(&fake, "session.mutate").len(), 2);
    assert_eq!(
        model_of(&opened(&hub).await.config_options),
        "anthropic:claude-sonnet-5"
    );
}

#[tokio::test]
async fn a_model_pick_refused_as_gone_twice_says_so() {
    let (fake, hub) = relayed().await;
    fake.answer_next_error("session.mutate", not_found());
    fake.answer_next_error("session.mutate", not_found());

    let error = hub
        .set_config_option(picked_sonnet())
        .await
        .expect_err("refused");

    assert_eq!(error, RpcError::unknown_session(&session()));
    assert_eq!(sent(&fake, "session.mutate").len(), 2);
}

#[tokio::test]
async fn a_deferred_model_hermes_does_not_apply_goes_back_to_the_one_it_kept() {
    for outcome in [
        json!({"operation": "model", "status": "refused", "reason": "model_resolution_failed",
               "target_model": "claude-sonnet-5",
               "model": "claude-opus-5-5", "provider": "anthropic"}),
        json!({"operation": "model", "status": "confirmation_required", "confirm": "token",
               "target_model": "claude-sonnet-5",
               "committed_model": "claude-opus-5-5", "committed_provider": "anthropic"}),
    ] {
        let (fake, hub) = relayed().await;
        fake.answer_next(
            "session.mutate",
            Ok(
                json!({"session_id": runtime(), "operation": "model", "status": "deferred",
                      "model": "claude-sonnet-5", "revision": REVISION,
                      "execution_generation": GENERATION}),
            ),
        );
        hub.set_config_option(picked_sonnet()).await.expect("set");
        let mut events = hub.events();

        fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
            "type": "session.updated", "session_id": runtime(), "payload": outcome,
        }}));

        let changed = common::until(&mut events, |event| match event {
            Event::SessionConfigChanged(changed) => Some(changed.clone()),
            _ => None,
        })
        .await;
        assert_eq!(
            model_of(&changed.config_options),
            "anthropic:claude-opus-5-5"
        );
    }
}
