//! Renaming, closing and deleting a chat.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::task::JoinHandle;
use uniji_orca::Hub;
use uniji_orca::testing::FakeOrca;
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{ContentBlock, PromptDelivery, PromptRequest};
use uniji_protocol::session::{
    CloseSessionRequest, DeleteSessionRequest, OpenSessionRequest, SetSessionTitleRequest,
    generated_title,
};
use uniji_server::backend::{Backend as _, Reply, Withdrawal};
use uniji_server::snapshot::SnapshotHold;

use crate::common::{chat, connected, heard, rows, tabs_of, turn, until};

fn title(id: &str, title: &str) -> SetSessionTitleRequest {
    SetSessionTitleRequest::new(id.to_string(), title.to_string())
}

fn close(id: &str) -> CloseSessionRequest {
    CloseSessionRequest::new(id.to_string())
}

fn delete(id: &str) -> DeleteSessionRequest {
    DeleteSessionRequest::new(id.to_string())
}

/// Checked on every poll, so a future polled after it never reads the host's answer first.
async fn reaches(holds: impl Fn() -> bool) {
    in_time(async {
        while !holds() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

async fn in_time<T>(answer: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), answer)
        .await
        .expect("in time")
}

async fn host() -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    fake.list_rows(json!([chat("one")]));
    fake.tabs(json!([tabs_of(&["one"])]));
    let hub = connected(&fake).await;
    (fake, hub)
}

/// A prompt to the chat `one` whose turn is running, answered on a task of its own.
fn spawn_later(hub: &Arc<Hub>, withdrawal: Withdrawal) -> JoinHandle<Reply> {
    let hub = Arc::clone(hub);
    tokio::spawn(async move {
        let request = PromptRequest::new("one", vec![ContentBlock::from("Later")]);
        hub.prompt(request, None, withdrawal).await
    })
}

#[tokio::test]
async fn a_rename_goes_to_orca_and_answers_the_title_it_stored() {
    let (fake, hub) = host().await;

    let renamed = hub
        .rename(title("one", "  Fix the build "))
        .await
        .expect("renames");

    assert_eq!(renamed["title"], "Fix the build");
    assert_eq!(
        fake.requests("agentSession.rename"),
        [json!({"sessionId": "one", "name": "Fix the build"})]
    );
}

#[tokio::test]
async fn a_generated_title_leaves_a_persons_one() {
    let (fake, hub) = host().await;
    hub.rename(title("one", "Mine")).await.expect("renames");

    let kept = hub
        .rename(generated_title(title("one", "Theirs")))
        .await
        .expect("answers");

    assert_eq!(kept["title"], "Mine");
    assert_eq!(fake.requests("agentSession.rename").len(), 1);
}

#[tokio::test]
async fn a_rename_of_a_blank_title_or_an_unknown_chat_asks_orca_nothing() {
    let (fake, hub) = host().await;

    let blank = hub.rename(title("one", "  ")).await.expect_err("refuses");
    let unknown = hub
        .rename(title("gone", "Name"))
        .await
        .expect_err("refuses");

    assert_eq!(blank, RpcError::title_empty());
    assert_eq!(unknown.code, error_code::RESOURCE_NOT_FOUND);
    assert_eq!(fake.requests("agentSession.rename"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_rename_made_in_orca_reaches_a_client() {
    let (fake, hub) = host().await;
    let mut events = hub.greet().await;
    let mut row = chat("one");
    row["conversationName"] = "Named in Orca".into();
    row["conversationNameSource"] = "user".into();

    fake.send_status(&json!({"type": "status", "session": row}));

    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(changed) if changed.session.title == "Named in Orca")
    })
    .await;
}

#[tokio::test]
async fn a_delete_asks_orca_even_for_a_chat_it_no_longer_streams() {
    let (fake, hub) = host().await;

    hub.delete(delete("closed-long-ago"))
        .await
        .expect("deletes");
    fake.refuse_deletes("not-found");
    hub.delete(delete("one")).await.expect("already gone");

    assert_eq!(
        fake.requests("agentSession.delete"),
        [
            json!({"sessionId": "closed-long-ago"}),
            json!({"sessionId": "one"})
        ]
    );
}

#[tokio::test]
async fn a_refused_delete_says_why() {
    let (fake, hub) = host().await;
    fake.refuse_deletes("workers");

    let refused = hub.delete(delete("one")).await.expect_err("refused");

    assert!(
        refused.message.contains("workers it dispatched"),
        "{}",
        refused.message
    );
    assert_eq!(rows(&hub).await.len(), 1);
}

#[tokio::test]
async fn a_delete_orca_will_not_take_is_an_error() {
    let (fake, hub) = host().await;
    fake.fail_deletes("invalid_argument");

    let refused = hub.delete(delete("one")).await.expect_err("refused");

    assert!(
        refused.message.contains("invalid_argument"),
        "{}",
        refused.message
    );
    assert_eq!(rows(&hub).await.len(), 1);
}

#[tokio::test]
async fn a_close_sends_no_queued_prompt_then_stops_the_turn_and_closes_the_chat() {
    let (fake, hub) = host().await;
    fake.journal("one", vec![turn("turn", "running")]);
    fake.queue_sends();
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let prompt = spawn_later(&hub, withdrawal);
    queued.await.expect("Orca queued it");

    hub.close(close("one")).await.expect("closes");

    let refused = prompt.await.expect("joins").expect_err("cancelled");
    assert_eq!(refused.code, error_code::REQUEST_CANCELLED);
    assert_eq!(fake.queued("one"), 0);
    let ended: Vec<String> = fake
        .methods()
        .into_iter()
        .filter(|method| {
            matches!(
                method.as_str(),
                "agentSession.queuedMessageDelete"
                    | "agentSession.queuedMessagesResume"
                    | "agentSession.cancel"
                    | "agentSession.close"
            )
        })
        .collect();
    assert_eq!(
        ended,
        [
            "agentSession.queuedMessageDelete",
            "agentSession.cancel",
            "agentSession.close"
        ]
    );
}

/// Opens the chat a close took off the list again, as Orca's history does.
async fn reopened(fake: &FakeOrca, hub: &Hub) {
    in_time(async {
        while !rows(hub).await.is_empty() {
            tokio::task::yield_now().await;
        }
        fake.tabs(json!([tabs_of(&["one"])]));
        fake.send_tabs(&tabs_of(&["one"]));
        while rows(hub).await.is_empty() {
            tokio::task::yield_now().await;
        }
    })
    .await;
}

/// Sends a prompt whose queued answer is read only once a close of its chat got as far as
/// `closed_to`, or is over and the chat open again, and answers the host and what the prompt was
/// refused with.
async fn closed_before_the_queued_answer_is_read(
    delivery: Option<PromptDelivery>,
    closed_to: &str,
) -> (FakeOrca, RpcError) {
    let (fake, hub) = host().await;
    fake.journal("one", vec![turn("turn", "running")]);
    fake.queue_sends();
    if delivery == Some(PromptDelivery::Steer) {
        let steers = json!({"models": [], "current": {}, "steering": "inject"});
        fake.options("one", steers);
        let open = OpenSessionRequest {
            session_id: "one".into(),
            limit: None,
        };
        hub.open_session(open, &SnapshotHold::none())
            .await
            .expect("opens");
    }
    let refused = {
        let request = PromptRequest::new("one", vec![ContentBlock::from("Later")]);
        let mut prompt = std::pin::pin!(hub.prompt(request, delivery, Withdrawal::never()));
        tokio::select! {
            biased;
            () = reaches(|| fake.queued("one") == 1) => {}
            answered = &mut prompt => panic!("answered while queued: {answered:?}"),
        }
        let mut closing = std::pin::pin!(hub.close(close("one")));
        let closed = tokio::select! {
            biased;
            () = reaches(|| !fake.requests(closed_to).is_empty()) => None,
            closed = &mut closing => Some(closed),
        };
        if closed.is_some() {
            reopened(&fake, &hub).await;
        }
        let refused = in_time(prompt).await.expect_err("cancelled");
        match closed {
            Some(closed) => closed,
            None => in_time(closing).await,
        }
        .expect("closes");
        refused
    };
    (fake, refused)
}

fn assert_withdrawn(fake: &FakeOrca, refused: &RpcError) {
    assert_eq!(refused.code, error_code::REQUEST_CANCELLED);
    assert_eq!(fake.queued("one"), 0);
    for sends in [
        "agentSession.queuedMessagesResume",
        "agentSession.queuedMessageSend",
    ] {
        assert_eq!(fake.requests(sends), Vec::<Value>::new(), "{sends}");
    }
}

#[tokio::test]
async fn a_prompt_orca_queued_as_its_chat_closes_is_answered_cancelled() {
    let (fake, refused) =
        closed_before_the_queued_answer_is_read(None, "agentSession.cancel").await;

    assert_withdrawn(&fake, &refused);
}

#[tokio::test]
async fn a_steer_orca_queued_as_its_chat_closes_is_not_sent() {
    let steer = Some(PromptDelivery::Steer);
    let (fake, refused) =
        closed_before_the_queued_answer_is_read(steer, "agentSession.cancel").await;

    assert_withdrawn(&fake, &refused);
}

#[tokio::test]
async fn a_prompt_orca_queued_before_its_chat_closed_and_reopened_is_answered_cancelled() {
    let (fake, refused) = closed_before_the_queued_answer_is_read(None, "never asked").await;

    assert_withdrawn(&fake, &refused);
}

#[tokio::test]
async fn a_queued_prompt_of_a_chat_closed_in_orca_is_answered_cancelled() {
    let (fake, hub) = host().await;
    fake.journal("one", vec![turn("turn", "running")]);
    fake.queue_sends();
    let prompt = spawn_later(&hub, Withdrawal::never());
    until(|| fake.queued("one") == 1).await;

    fake.send_tabs(&tabs_of(&[]));

    let refused = prompt.await.expect("joins").expect_err("cancelled");
    assert_eq!(refused.code, error_code::REQUEST_CANCELLED);
    assert_eq!(fake.queued("one"), 0);
}

#[tokio::test]
async fn a_close_of_an_idle_or_unknown_chat_succeeds() {
    let (fake, hub) = host().await;
    fake.journal("one", Vec::new());
    let mut events = hub.greet().await;

    hub.close(close("one")).await.expect("closes");
    hub.close(close("gone")).await.expect("answers");

    heard(
        &mut events,
        |event| matches!(event, Event::SessionDeleted(deleted) if deleted.session_id == "one"),
    )
    .await;
    assert_eq!(rows(&hub).await, []);

    assert_eq!(
        fake.requests("agentSession.close"),
        [json!({"sessionId": "one"})]
    );
}

#[tokio::test]
async fn a_queue_orca_paused_to_close_the_chat_is_not_resumed() {
    let (fake, hub) = host().await;
    fake.journal("one", vec![turn("turn", "running")]);
    fake.queue_sends();
    let prompt = spawn_later(&hub, Withdrawal::never());
    until(|| fake.queued("one") == 1).await;

    // The journal's pause arrives before the tab stream says anything.
    fake.tabs(json!([tabs_of(&[])]));
    fake.pause_queue("one");

    let refused = prompt.await.expect("joins").expect_err("cancelled");
    assert_eq!(refused.code, error_code::REQUEST_CANCELLED);
    assert_eq!(fake.queued("one"), 0);
    assert_eq!(
        fake.requests("agentSession.queuedMessagesResume"),
        Vec::<Value>::new()
    );
}

#[tokio::test]
async fn a_closed_chats_card_orca_keeps_is_not_answered_cancelled() {
    let (fake, hub) = host().await;
    fake.journal("one", vec![turn("turn", "running")]);
    fake.queue_sends();
    fake.refuse_card_deletes("runtime_error");
    let prompt = spawn_later(&hub, Withdrawal::never());
    until(|| fake.queued("one") == 1).await;

    fake.tabs(json!([tabs_of(&[])]));
    fake.pause_queue("one");

    let unanswered = prompt.await.expect("joins").expect_err("unanswered");
    assert_ne!(unanswered.code, error_code::REQUEST_CANCELLED);
    assert!(unanswered.message.contains("kept its card"), "{unanswered}");
    assert_eq!(fake.queued("one"), 1);
}

#[tokio::test]
async fn a_generated_title_leaves_one_given_in_orca() {
    let (fake, hub) = host().await;
    let mut events = hub.greet().await;
    let mut row = chat("one");
    row["conversationName"] = "Named in Orca".into();
    row["conversationNameSource"] = "user".into();
    fake.send_status(&json!({"type": "status", "session": row}));
    heard(&mut events, |event| {
        matches!(event, Event::SessionChanged(_))
    })
    .await;

    let kept = hub
        .rename(generated_title(title("one", "Theirs")))
        .await
        .expect("answers");

    assert_eq!(kept["title"], "Named in Orca");
    assert_eq!(fake.requests("agentSession.rename"), Vec::<Value>::new());
}

#[tokio::test]
async fn a_title_given_at_the_start_names_the_chat() {
    let (fake, hub) = host().await;
    let request = uniji_protocol::session::NewSessionRequest {
        cwd: Some("/repo".into()),
        ..Default::default()
    };
    let request = uniji_protocol::daemon::titled(request, Some("é".repeat(201)));

    let created = hub.new_session(request).await.expect("creates");

    assert_eq!(
        fake.requests("agentSession.rename"),
        [json!({"sessionId": created["sessionId"], "name": "é".repeat(200)})]
    );
}
