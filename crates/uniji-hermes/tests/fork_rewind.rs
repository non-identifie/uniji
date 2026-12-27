//! `_sh.uniji/session/rewind` and `session/fork` through the translator, against the recorded tape.

use crate::common;

use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::entry::TranscriptEntry;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::prompt::{ContentBlock, PromptRequest, PromptRequestExt};
use uniji_protocol::session::{ForkSessionRequest, RewindMode, RewindRequest, SessionOrigin};
use uniji_server::backend::{Backend, Withdrawal};

use common::{answer_turn, connected, opened, prompt, sent, turn_event, user_messages};

const FORK_RUNTIME: &str = "f0f0f0f0";
const FORK: &str = "20260101_050000_cdfa7f";

async fn prompt_turn(fake: &FakeHermes, hub: &Hub, text: &str, answer: Value) {
    let mut events = hub.events();
    answer_turn(fake, answer);
    prompt(hub, text).await;
    common::until_turn_end(&mut events).await;
}

/// The recorded session with two prompts: one resumed (row 2231), one sent here (row 2233).
async fn two_prompts() -> (FakeHermes, std::sync::Arc<Hub>, Vec<TranscriptEntry>) {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.skip("prompt.submit", 1);
    prompt_turn(
        &fake,
        &hub,
        "ready",
        json!({"status": "streaming", "user_row_id": 2233}),
    )
    .await;
    let entries = opened(&hub).await.transcript;
    (fake, hub, entries)
}

fn message_id(entry: &TranscriptEntry) -> String {
    match &entry.body {
        uniji_protocol::entry::EntryBody::UserMessage(message) => message.message_id.to_string(),
        other => panic!("not a prompt: {other:?}"),
    }
}

fn rewind_to(entry: &TranscriptEntry, mode: RewindMode) -> RewindRequest {
    RewindRequest {
        session_id: common::session(),
        message_id: message_id(entry),
        mode,
    }
}

fn cut_answer(survivors: &Value) -> Value {
    json!({"status": "streaming", "user_row_id": 2300, "survivor_user_row_ids": survivors})
}

fn answer_cut_submit(fake: &FakeHermes, survivors: &Value) {
    fake.answer_next("prompt.submit", Ok(cut_answer(survivors)));
}

#[tokio::test]
async fn a_rewind_cuts_the_transcript_and_tells_clients_to_reread() {
    let (fake, hub, entries) = two_prompts().await;
    let prompts = user_messages(&entries);
    let mut events = hub.events();

    hub.rewind(rewind_to(prompts[1], RewindMode::Conversation))
        .await
        .expect("rewound");

    let at = entries
        .iter()
        .position(|entry| entry.id == prompts[1].id)
        .expect("the second prompt");
    assert_eq!(opened(&hub).await.transcript.as_slice(), &entries[..at]);
    assert!(matches!(
        events.try_recv().expect("a push").0,
        Event::TranscriptReplaced(_)
    ));
    let submits = sent(&fake, "prompt.submit");
    assert!(
        submits
            .iter()
            .all(|submit| submit.get("confirm_truncate").is_none()),
        "the rewind itself sent a cut: {submits:?}"
    );
}

#[tokio::test]
async fn the_next_prompt_carries_the_cut_at_the_rewound_prompts_row() {
    let (fake, hub, entries) = two_prompts().await;
    let prompts = user_messages(&entries);
    hub.rewind(rewind_to(prompts[1], RewindMode::Conversation))
        .await
        .expect("rewound");
    answer_cut_submit(&fake, &json!([2231]));

    prompt(&hub, "again").await;

    let submits = sent(&fake, "prompt.submit");
    let cut = submits.last().expect("a submit");
    assert_eq!(cut["text"], "again");
    assert_eq!(cut["truncate_before_row_id"], 2233);
    assert_eq!(cut["confirm_truncate"], true);
    assert!(cut.get("confirm_empty_truncate").is_none(), "{cut}");
    assert!(cut.get("confirm_deep_truncate").is_none(), "{cut}");
}

#[tokio::test]
async fn a_rewind_to_the_first_prompt_confirms_the_empty_and_deep_cut() {
    let (fake, hub, entries) = two_prompts().await;
    let prompts = user_messages(&entries);
    hub.rewind(rewind_to(prompts[0], RewindMode::Conversation))
        .await
        .expect("rewound");
    assert_eq!(user_messages(&opened(&hub).await.transcript).len(), 0);
    answer_cut_submit(&fake, &json!([]));

    prompt(&hub, "from scratch").await;

    let submits = sent(&fake, "prompt.submit");
    let cut = submits.last().expect("a submit");
    assert_eq!(cut["truncate_before_row_id"], 2231);
    assert_eq!(cut["confirm_empty_truncate"], true);
    assert_eq!(cut["confirm_deep_truncate"], true);
}

#[tokio::test]
async fn a_cut_is_sent_once() {
    let (fake, hub, entries) = two_prompts().await;
    hub.rewind(rewind_to(
        user_messages(&entries)[1],
        RewindMode::Conversation,
    ))
    .await
    .expect("rewound");
    prompt_turn(&fake, &hub, "again", cut_answer(&json!([2231]))).await;
    fake.answer_next(
        "prompt.submit",
        Ok(json!({"status": "streaming", "user_row_id": 2302})),
    );

    prompt(&hub, "and again").await;

    let submits = sent(&fake, "prompt.submit");
    let last = submits.last().expect("a submit");
    assert_eq!(last["text"], "and again");
    assert!(last.get("truncate_before_row_id").is_none(), "{last}");
}

#[tokio::test]
async fn a_refused_cut_is_carried_by_the_next_prompt_again() {
    let (fake, hub, entries) = two_prompts().await;
    hub.rewind(rewind_to(
        user_messages(&entries)[1],
        RewindMode::Conversation,
    ))
    .await
    .expect("rewound");
    fake.answer_next("prompt.submit", Err((4018, "stale target")));
    hub.prompt(
        PromptRequest::text(common::session(), "again"),
        Withdrawal::never(),
    )
    .await
    .expect_err("refused");
    answer_cut_submit(&fake, &json!([2231]));

    prompt(&hub, "again").await;

    let submits = sent(&fake, "prompt.submit");
    assert_eq!(
        submits.last().expect("a submit")["truncate_before_row_id"],
        2233
    );
}

#[tokio::test]
async fn a_rewind_after_a_cut_names_the_rows_hermes_rebound() {
    let (fake, hub, entries) = two_prompts().await;
    hub.rewind(rewind_to(
        user_messages(&entries)[1],
        RewindMode::Conversation,
    ))
    .await
    .expect("rewound");
    prompt_turn(&fake, &hub, "again", cut_answer(&json!([4100]))).await;
    let entries = opened(&hub).await.transcript;
    hub.rewind(rewind_to(
        user_messages(&entries)[0],
        RewindMode::Conversation,
    ))
    .await
    .expect("rewound");
    answer_cut_submit(&fake, &json!([]));

    prompt(&hub, "from scratch").await;

    let submits = sent(&fake, "prompt.submit");
    assert_eq!(
        submits.last().expect("a submit")["truncate_before_row_id"],
        4100
    );
}

#[tokio::test]
async fn a_rewind_hermes_cannot_take_back_is_refused_and_changes_nothing() {
    let (_fake, hub, entries) = two_prompts().await;
    let mut events = hub.events();

    let files = hub
        .rewind(rewind_to(user_messages(&entries)[1], RewindMode::Files))
        .await
        .expect_err("refused");
    let unknown = hub
        .rewind(RewindRequest {
            session_id: common::session(),
            message_id: "msg-nowhere".into(),
            mode: RewindMode::Conversation,
        })
        .await
        .expect_err("refused");

    assert!(files.is_rewind_unsupported(), "{files:?}");
    assert_eq!(unknown.code, error_code::INVALID_PARAMS);
    assert_eq!(unknown.reason(), Some("noForkPoint"));
    assert_eq!(opened(&hub).await.transcript, entries);
    assert!(events.try_recv().is_err(), "a refused rewind published");
}

#[tokio::test]
async fn a_rewind_during_a_running_turn_is_refused() {
    let (fake, hub, entries) = two_prompts().await;
    fake.answer_next_behind(
        "prompt.submit",
        vec![turn_event("message.start", &json!({}))],
        Ok(json!({"status": "streaming", "user_row_id": 2240})),
    );
    prompt(&hub, "run a shell call").await;

    let error = hub
        .rewind(rewind_to(
            user_messages(&entries)[1],
            RewindMode::Conversation,
        ))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::TURN_RUNNING);
    assert_eq!(error.reason(), None);
    assert_eq!(
        user_messages(&opened(&hub).await.transcript).len(),
        user_messages(&entries).len() + 1,
        "a refused rewind cuts nothing"
    );
}

fn fork_of(message_id: Option<String>, prompt: Option<&str>) -> ForkSessionRequest {
    let mut fork = ForkSessionRequest::new(common::session());
    if let Some(message_id) = message_id {
        fork = fork.with_message_id(message_id);
    }
    if let Some(text) = prompt {
        fork = fork.with_prompt(vec![ContentBlock::from(text.to_string())]);
    }
    fork
}

/// Hermes' branch of the recorded session: its two prompts, at rows of its own.
fn answer_branch(fake: &FakeHermes, entries: &[TranscriptEntry]) {
    fake.answer_next(
        "session.branch_stored",
        Ok(json!({"session_id": FORK_RUNTIME, "stored_session_id": FORK, "message_count": 4})),
    );
    let text = |at: usize| user_messages(entries)[at].body.text().expect("text");
    fake.answer_next(
        "session.resume",
        Ok(
            json!({"session_id": FORK_RUNTIME, "running": false, "messages": [
                {"role": "user", "row_id": 5001, "text": text(0)},
                {"role": "assistant", "row_id": 5002, "text": "ready"},
                {"role": "user", "row_id": 5003, "text": text(1)},
                {"role": "assistant", "row_id": 5004, "text": "done"},
            ]}),
        ),
    );
}

#[tokio::test]
async fn a_fork_branches_the_stored_session_and_is_listed() {
    let (fake, hub, entries) = two_prompts().await;
    answer_branch(&fake, &entries);

    let forked = hub.fork(fork_of(None, None)).await.expect("forked");

    assert_eq!(forked["sessionId"], FORK);
    assert_eq!(
        forked["_meta"]["sh.uniji/sessionFork"],
        json!({"history": "verbatim"})
    );
    assert_eq!(
        sent(&fake, "session.branch_stored"),
        vec![json!({"parent_session_id": common::session()})]
    );
    let listed = common::listed(&hub).await;
    let row = listed
        .iter()
        .find(|session| session.id == FORK)
        .expect("listed");
    assert_eq!(row.uniji.parent, Some(common::session()));
    assert_eq!(
        row.uniji.origin,
        Some(Box::new(SessionOrigin::forked(common::session())))
    );
    let fork = common::open(&hub, FORK).await.expect("opened");
    assert!(
        fork["transcript"]
            .as_array()
            .is_some_and(|transcript| !transcript.is_empty())
    );
}

/// Only the dashboard's row names the source: `session.list` leaves `_branched_from` out.
#[tokio::test]
async fn a_fork_stays_under_its_source_once_hermes_lists_it() {
    let (fake, hub, entries) = two_prompts().await;
    answer_branch(&fake, &entries);
    hub.fork(fork_of(None, None)).await.expect("forked");
    let branch = json!({"id": FORK, "title": "Branched in Hermes", "message_count": 4});
    let mut rows = common::taped_rows();
    rows.push(branch.clone());
    fake.answer_next("session.list", Ok(json!({"sessions": rows})));
    let mut stored = branch;
    stored["_branched_from"] = json!(common::session());
    fake.list_rest(vec![stored]);

    let listed = common::listed(&hub).await;

    let row = listed
        .iter()
        .find(|session| session.id == FORK)
        .expect("listed");
    assert_eq!(row.title, "Branched in Hermes");
    assert_eq!(row.uniji.parent, Some(common::session()));
    assert_eq!(
        row.uniji.origin,
        Some(Box::new(SessionOrigin::forked(common::session())))
    );
}

#[tokio::test]
async fn a_fork_before_a_prompt_cuts_the_branch_there_with_its_first_prompt() {
    let (fake, hub, entries) = two_prompts().await;
    answer_branch(&fake, &entries);
    answer_cut_submit(&fake, &json!([5001]));

    let target = message_id(user_messages(&entries)[1]);
    hub.fork(fork_of(Some(target), Some("try a queue")))
        .await
        .expect("forked");

    let submits = sent(&fake, "prompt.submit");
    let first = submits.last().expect("a submit");
    assert_eq!(first["session_id"], FORK_RUNTIME);
    assert_eq!(first["text"], "try a queue");
    assert_eq!(first["truncate_before_row_id"], 5003);
    assert_eq!(first["confirm_truncate"], true);
    let source = opened(&hub).await.transcript;
    assert_eq!(source, entries, "the source changed");
}

#[tokio::test]
async fn a_fork_of_a_session_rewound_but_not_yet_cut_leaves_out_what_the_rewind_dropped() {
    let (fake, hub, entries) = two_prompts().await;
    hub.rewind(rewind_to(
        user_messages(&entries)[1],
        RewindMode::Conversation,
    ))
    .await
    .expect("rewound");
    answer_branch(&fake, &entries);
    answer_cut_submit(&fake, &json!([5001]));

    hub.fork(fork_of(None, Some("try a queue")))
        .await
        .expect("forked");

    let submits = sent(&fake, "prompt.submit");
    let first = submits.last().expect("a submit");
    assert_eq!(first["session_id"], FORK_RUNTIME);
    assert_eq!(first["truncate_before_row_id"], 5003);
}

#[tokio::test]
async fn a_fork_whose_first_prompt_is_refused_leaves_no_session() {
    let (fake, hub, entries) = two_prompts().await;
    answer_branch(&fake, &entries);
    fake.answer_next("prompt.submit", Err((4010, "the agent is still building")));
    for method in ["session.close", "session.delete"] {
        fake.answer_next(method, Ok(json!({})));
    }

    hub.fork(fork_of(None, Some("try a queue")))
        .await
        .expect_err("refused");

    assert_eq!(
        sent(&fake, "session.delete"),
        vec![json!({"session_id": FORK})]
    );
    let listed = common::listed(&hub).await;
    assert!(listed.iter().all(|session| session.id != FORK));
}

#[tokio::test]
async fn a_refused_fork_whose_delete_fails_names_the_branch_it_leaves() {
    let (fake, hub, entries) = two_prompts().await;
    answer_branch(&fake, &entries);
    fake.answer_next("prompt.submit", Err((4010, "the agent is still building")));
    fake.answer_next("session.close", Ok(json!({})));
    fake.answer_next("session.delete", Err((5000, "the store is locked")));

    let error = hub
        .fork(fork_of(None, Some("try a queue")))
        .await
        .expect_err("refused");

    assert!(
        error
            .message
            .contains(&format!("the fork {FORK} it made is left behind"))
            && error.message.contains("the store is locked"),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_fork_from_an_unknown_prompt_is_refused_before_hermes_branches() {
    let (fake, hub, _) = two_prompts().await;

    let error = hub
        .fork(fork_of(Some("msg-nowhere".into()), None))
        .await
        .expect_err("refused");

    assert_eq!(error.code, error_code::INVALID_PARAMS);
    assert_eq!(sent(&fake, "session.branch_stored"), Vec::<Value>::new());
}

#[tokio::test]
async fn every_hermes_session_grants_a_verbatim_fork_and_a_conversation_rewind() {
    let (_fake, hub) = connected().await;

    let grant = Backend::fork_capability(hub.as_ref(), &common::session())
        .await
        .expect("answered");
    let listed = common::listed(&hub).await;

    assert_eq!(
        serde_json::to_value(grant).expect("json"),
        json!({"history": ["verbatim"]})
    );
    let turn = &listed.first().expect("a session").uniji.capabilities;
    assert_eq!(
        serde_json::to_value(&turn.rewind).expect("json"),
        json!({"modes": ["conversation"], "duringTurn": "refuse"})
    );
}

#[tokio::test]
async fn a_fork_sets_its_starting_values_on_the_branch() {
    let (fake, hub, entries) = two_prompts().await;
    answer_branch(&fake, &entries);
    fake.answer_next("config.set", Ok(json!({"key": "fast", "value": "fast"})));

    hub.fork(ForkSessionRequest {
        config_options: vec![
            uniji_protocol::session_options::InitialSessionConfigOption::new(
                "fast",
                uniji_protocol::session_options::SessionConfigOptionValue::Boolean { value: true },
            ),
        ],
        ..fork_of(None, None)
    })
    .await
    .expect("forked");

    let set = &sent(&fake, "config.set")[0];
    assert_eq!(set["session_id"], FORK_RUNTIME);
    assert_eq!(set["key"], "fast");
}

#[tokio::test]
async fn a_fork_s_prompt_carries_an_upload_to_its_source() {
    let (fake, hub, entries) = two_prompts().await;
    let link: ContentBlock = serde_json::from_value(
        hub.upload(UploadFileRequest {
            session_id: common::session(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: "aGVsbG8K".into(),
        })
        .expect("uploaded"),
    )
    .expect("a resource_link");
    answer_branch(&fake, &entries);
    fake.answer_next(
        "file.attach",
        Ok(json!({"attached": true, "ref_text": "@file:notes.txt"})),
    );

    hub.fork(
        ForkSessionRequest::new(common::session())
            .with_prompt(vec![ContentBlock::from("read it".to_string()), link]),
    )
    .await
    .expect("forked");

    let attach = sent(&fake, "file.attach");
    assert_eq!(attach.len(), 1);
    assert_eq!(attach[0]["session_id"], FORK_RUNTIME);
    let submits = sent(&fake, "prompt.submit");
    let first = submits.last().expect("a submit");
    assert_eq!(first["session_id"], FORK_RUNTIME);
    assert_eq!(first["text"], "@file:notes.txt\n\nread it");
}
