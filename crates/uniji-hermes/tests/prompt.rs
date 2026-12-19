//! A Uniji protocol prompt through the translator, against the recorded tape.

use crate::common;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_protocol::entry::EntryBody;
use uniji_protocol::file::{FetchFileRequest, UploadFileRequest};
use uniji_protocol::prompt::AudioContent;
use uniji_protocol::prompt::{ContentBlock, ImageContent, PromptRequest, PromptRequestExt};
use uniji_protocol::session::{ListSessionsRequest, OpenSessionRequest, OpenSessionResponse};
use uniji_server::backend::Withdrawal;
use uniji_server::snapshot::SnapshotHold;

use common::{connected, connected_to, session, until_turn_end};

async fn opened(hub: &uniji_hermes::Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: session(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

#[tokio::test]
async fn a_prompt_streams_the_reply_and_ends_the_turn() {
    let (_fake, hub) = connected().await;
    opened(&hub).await;
    let mut events = hub.events();

    hub.prompt(
        PromptRequest::text(session(), "Reply with exactly the word: ready"),
        Withdrawal::never(),
    )
    .await
    .expect("accepted");
    let heard = until_turn_end(&mut events).await;

    let Some(ended) = heard.last().and_then(|(event, _)| event.turn_end()) else {
        panic!("expected the turn's end");
    };
    assert_eq!(ended.stop_reason.as_deref(), Some("end_turn"));
    let after = opened(&hub).await;
    let [user, agent, end] = &after.transcript[after.transcript.len() - 3..] else {
        panic!("expected a turn at the end");
    };
    assert!(matches!(user.body, EntryBody::UserMessage(_)));
    assert!(matches!(agent.body, EntryBody::AgentMessage(_)));
    assert!(matches!(end.body, EntryBody::TurnEnd(_)));
    assert_eq!(agent.body.text().as_deref(), Some("ready"));
    assert_eq!(after.state, uniji_protocol::session::SessionState::Idle);
}

/// Hermes keeps nothing beside a prompt's text.
#[tokio::test]
async fn a_prompt_naming_a_sender_still_reads_as_the_persons() {
    let (_fake, hub) = connected().await;
    opened(&hub).await;
    let mut events = hub.events();
    let mut request = PromptRequest::text(session(), "Reply with exactly the word: ready");
    uniji_protocol::prompt::name_sender(&mut request.meta, "another-session".to_string());

    hub.prompt(request, Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let after = opened(&hub).await;
    let [user, _, _] = &after.transcript[after.transcript.len() - 3..] else {
        panic!("expected a turn at the end");
    };
    assert!(matches!(user.body, EntryBody::UserMessage(_)), "{user:?}");
}

#[tokio::test]
async fn every_call_after_resume_names_the_runtime_id() {
    // `sessions.changed` spawns a session-list refresh whose calls race the assertion.
    let (fake, hub) = connected_to(&common::tape_without("sessions.changed")).await;
    opened(&hub).await;
    let mut events = hub.events();
    hub.prompt(PromptRequest::text(session(), "hello"), Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let requests = fake.requests();
    let resumed = requests
        .iter()
        .position(|request| request["method"] == "session.resume")
        .expect("a resume");
    let after: Vec<&Value> = requests[resumed + 1..].iter().collect();
    let methods: Vec<&Value> = after.iter().map(|request| &request["method"]).collect();
    assert_eq!(
        methods,
        [
            &json!("model.options"),
            &json!("commands.catalog"),
            &json!("prompt.submit")
        ]
    );
    assert_ne!(common::runtime(), session());
    for request in after {
        assert_eq!(
            request["params"]["session_id"],
            json!(common::runtime()),
            "{request}"
        );
    }
    assert_eq!(requests[resumed]["params"]["session_id"], json!(session()));
}

#[tokio::test]
async fn every_prompt_is_sent_queued_so_it_never_redirects_a_running_turn() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.hold_events();
    hub.prompt(PromptRequest::text(session(), "first"), Withdrawal::never())
        .await
        .expect("accepted");

    let queued = {
        let hub = std::sync::Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(
                PromptRequest::text(session(), "second"),
                Withdrawal::never(),
            )
            .await
        })
    };
    common::seen(&fake, "prompt.submit", 2).await;

    let submits: Vec<Value> = fake
        .requests()
        .into_iter()
        .filter(|request| request["method"] == "prompt.submit")
        .collect();
    assert_eq!(submits[0]["params"]["queued"], json!(true));
    assert_eq!(submits[1]["params"]["queued"], json!(true));
    queued.abort();
}

#[tokio::test]
async fn listing_does_not_resume_a_session() {
    let (fake, hub) = connected().await;

    hub.list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");

    assert!(
        fake.requests()
            .iter()
            .all(|request| request["method"] != "session.resume")
    );
}

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGP4z8DwHwAFAAH/iZk9HQAAAABJRU5ErkJggg==";
const STAGED: &str = "/Users/demo/.hermes/images/upload_1.png";

fn with_image(text: &str) -> PromptRequest {
    PromptRequest::new(
        session(),
        vec![
            ContentBlock::from(text.to_string()),
            ContentBlock::Image(ImageContent::new(PNG, "image/png")),
        ],
    )
}

fn methods(requests: &[Value]) -> Vec<&str> {
    requests
        .iter()
        .filter_map(|request| request["method"].as_str())
        .collect()
}

#[tokio::test]
async fn an_image_is_staged_on_the_runtime_before_the_prompt_is_submitted() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    let mut events = hub.events();

    hub.prompt(with_image("What colour is this?"), Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let requests = fake.requests();
    let attach = requests
        .iter()
        .position(|request| request["method"] == "image.attach_bytes")
        .expect("an attach");
    let submit = requests
        .iter()
        .position(|request| request["method"] == "prompt.submit")
        .expect("a submit");
    assert!(attach < submit);
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(requests[attach]["params"]);
    assert_eq!(
        requests[submit]["params"]["text"],
        json!("What colour is this?")
    );
    assert!(!methods(&requests).contains(&"image.detach"));
}

#[tokio::test]
async fn the_prompt_s_image_is_linked_in_its_message_and_fetched_from_the_link() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    let mut events = hub.events();

    hub.prompt(with_image("What colour is this?"), Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let after = opened(&hub).await;
    let users = common::user_messages(&after.transcript);
    let EntryBody::UserMessage(sent) = &users.last().expect("the prompt").body else {
        unreachable!("user_messages answers user messages");
    };
    let content = serde_json::to_value(&sent.content).expect("content as JSON");
    assert_eq!(content[0]["text"], "What colour is this?");
    let link = &content[1];
    assert_eq!(link["type"], "resource_link");
    assert_eq!(link["name"], "image-1.png");
    assert_eq!(link["mimeType"], "image/png");
    assert_eq!(content.as_array().map(Vec::len), Some(2));
    let fetched = hub
        .fetch(FetchFileRequest {
            agent: None,
            uri: link["uri"].as_str().expect("a uri").to_string(),
            preview: None,
            session_id: Some(session()),
        })
        .await
        .expect("fetched");
    assert_eq!(fetched["blob"], PNG);
    assert_eq!(fetched["mimeType"], "image/png");
}

#[tokio::test]
async fn audio_is_refused_before_anything_is_sent() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = fake.requests().len();

    let refused = hub
        .prompt(
            PromptRequest::new(
                session(),
                vec![
                    ContentBlock::Image(ImageContent::new(PNG, "image/png")),
                    ContentBlock::Audio(AudioContent::new("AAAA", "audio/wav")),
                ],
            ),
            Withdrawal::never(),
        )
        .await;

    assert!(refused.is_err());
    assert_eq!(fake.requests().len(), before);
}

#[tokio::test]
async fn a_refused_submit_detaches_the_images_it_staged() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    fake.answer_next("prompt.submit", Err((4090, "busy")));
    fake.answer_next("image.detach", Ok(json!({"detached": true, "count": 0})));

    let refused = hub
        .prompt(with_image("What colour is this?"), Withdrawal::never())
        .await;

    assert!(refused.is_err());
    let detach = fake
        .requests()
        .into_iter()
        .find(|request| request["method"] == "image.detach")
        .expect("a detach");
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(detach["params"]);
}

#[tokio::test]
async fn a_refused_attach_submits_nothing_and_detaches_what_it_staged() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    fake.answer_next(
        "image.attach_bytes",
        Err((4016, "unsupported image extension: .bin")),
    );
    fake.answer_next("image.detach", Ok(json!({"detached": true, "count": 0})));
    let mut prompt = with_image("Compare these");
    prompt
        .prompt
        .push(ContentBlock::Image(ImageContent::new(PNG, "image/png")));

    let refused = hub.prompt(prompt, Withdrawal::never()).await;

    assert!(refused.is_err());
    let sent = fake.requests();
    let methods = methods(&sent);
    assert!(!methods.contains(&"prompt.submit"));
    assert_eq!(
        methods
            .iter()
            .filter(|method| **method == "image.detach")
            .count(),
        1
    );
}

fn count(fake: &uniji_hermes::testing::FakeHermes, method: &str) -> usize {
    fake.requests()
        .iter()
        .filter(|request| request["method"] == method)
        .count()
}

#[tokio::test]
async fn no_prompt_is_submitted_until_hermes_admits_the_turn_holding_the_images() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    fake.hold_events();
    hub.prompt(with_image("What colour is this?"), Withdrawal::never())
        .await
        .expect("accepted");

    let next = {
        let hub = std::sync::Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(
                PromptRequest::text(session(), "and then"),
                Withdrawal::never(),
            )
            .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(count(&fake, "prompt.submit"), 1);

    fake.release_events();
    common::seen(&fake, "prompt.submit", 2).await;
    next.abort();
}

#[tokio::test]
async fn no_image_is_staged_until_hermes_admits_the_turn_before_it() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.hold_events();
    hub.prompt(PromptRequest::text(session(), "first"), Withdrawal::never())
        .await
        .expect("accepted");

    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    let next = {
        let hub = std::sync::Arc::clone(&hub);
        tokio::spawn(async move {
            hub.prompt(with_image("What colour is this?"), Withdrawal::never())
                .await
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(count(&fake, "image.attach_bytes"), 0);

    fake.release_events();
    common::seen(&fake, "image.attach_bytes", 1).await;
    next.abort();
}

#[tokio::test]
async fn a_cancel_before_the_submit_withdraws_the_prompt_and_its_images() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let before = opened(&hub).await.transcript;
    fake.delay("image.attach_bytes");
    fake.answer_next(
        "image.attach_bytes",
        Ok(json!({"attached": true, "path": STAGED, "count": 1})),
    );
    fake.answer_next("image.detach", Ok(json!({"detached": true, "count": 0})));
    let sending = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.prompt(with_image("What colour is this?"), Withdrawal::never())
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !methods(&fake.requests()).contains(&"image.attach_bytes") {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the image is being staged");

    hub.cancel(common::cancel_params())
        .await
        .expect("an accepted prompt is cancellable");
    fake.release("image.attach_bytes");

    let withdrawn = sending.await.expect("joined").expect_err("withdrawn");
    assert_eq!(
        withdrawn.code,
        uniji_protocol::envelope::error_code::REQUEST_CANCELLED
    );
    let requests = fake.requests();
    let sent = methods(&requests);
    assert!(!sent.contains(&"prompt.submit"), "{sent:?}");
    assert!(!sent.contains(&"session.interrupt"), "{sent:?}");
    assert!(sent.contains(&"image.detach"), "{sent:?}");
    let after = opened(&hub).await;
    assert_eq!(after.transcript, before);
    assert_eq!(after.state, uniji_protocol::session::SessionState::Idle);
}

#[tokio::test]
async fn a_cancel_of_a_prompt_behind_another_clients_turn_interrupts_that_turn() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "queued"})));
    fake.answer_next(
        "session.interrupt",
        Ok(json!({"status": "not_interrupted"})),
    );
    let (_withdraw, queued, withdrawal) = Withdrawal::new();
    let sending = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(session(), "hello"), withdrawal)
                .await
        }
    });
    queued.await.expect("queued behind the other client's turn");
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    hub.cancel(common::cancel_params()).await.expect("accepted");

    assert!(methods(&fake.requests()).contains(&"session.interrupt"));
    assert!(!sending.is_finished(), "Hermes kept the queued prompt");
    sending.abort();
}

#[tokio::test]
async fn a_cancel_while_hermes_takes_a_prompt_interrupts_the_turn_it_opens() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.delay("prompt.submit");
    fake.answer_next("session.interrupt", Ok(json!({"status": "interrupted"})));
    let sending = tokio::spawn({
        let hub = std::sync::Arc::clone(&hub);
        async move {
            hub.prompt(PromptRequest::text(session(), "hello"), Withdrawal::never())
                .await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while !methods(&fake.requests()).contains(&"prompt.submit") {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("Hermes heard the prompt");

    hub.cancel(common::cancel_params()).await.expect("accepted");
    assert!(!methods(&fake.requests()).contains(&"session.interrupt"));
    fake.release("prompt.submit");

    sending.await.expect("joined").expect("handed over");
    assert!(methods(&fake.requests()).contains(&"session.interrupt"));
}

const NOTES: &str = "aGVsbG8K";
const NOTES_REF: &str = "@file:.hermes/attachments/notes.txt";

fn upload(hub: &uniji_hermes::Hub, session_id: &str) -> ContentBlock {
    let link = hub
        .upload(UploadFileRequest {
            session_id: session_id.into(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: NOTES.into(),
        })
        .expect("uploaded");
    serde_json::from_value(link).expect("a resource_link")
}

fn with_file(text: &str, link: &ContentBlock) -> PromptRequest {
    PromptRequest::new(
        session(),
        vec![ContentBlock::from(text.to_string()), link.clone()],
    )
}

fn answer_attach(fake: &uniji_hermes::testing::FakeHermes) {
    fake.answer_next(
        "file.attach",
        Ok(json!({"attached": true, "name": "notes.txt", "ref_text": NOTES_REF, "uploaded": true})),
    );
}

#[tokio::test]
async fn an_upload_is_attached_and_its_ref_leads_the_submitted_text() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let link = upload(&hub, &session());
    answer_attach(&fake);
    let mut events = hub.events();

    hub.prompt(with_file("Summarise this", &link), Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let requests = fake.requests();
    let attach = requests
        .iter()
        .position(|request| request["method"] == "file.attach")
        .expect("an attach");
    let submit = requests
        .iter()
        .position(|request| request["method"] == "prompt.submit")
        .expect("a submit");
    assert!(attach < submit);
    assert_eq!(
        requests[attach]["params"]["data_url"],
        format!("data:text/plain;base64,{NOTES}")
    );
    assert_eq!(requests[attach]["params"]["name"], "notes.txt");
    assert_eq!(
        requests[submit]["params"]["text"],
        format!("{NOTES_REF}\n\nSummarise this")
    );
    let after = opened(&hub).await;
    let users = common::user_messages(&after.transcript);
    let EntryBody::UserMessage(sent) = &users.last().expect("the prompt").body else {
        unreachable!("user_messages answers user messages");
    };
    let content = serde_json::to_value(&sent.content).expect("content as JSON");
    assert_eq!(content[0]["text"], "Summarise this");
    assert_eq!(content[1], serde_json::to_value(&link).expect("the link"));
    let fetched = hub
        .fetch(FetchFileRequest {
            agent: None,
            uri: content[1]["uri"].as_str().expect("a uri").to_string(),
            preview: None,
            session_id: Some(session()),
        })
        .await
        .expect("fetched");
    assert_eq!(fetched["blob"], NOTES);
}

#[tokio::test]
async fn an_upload_is_carried_once() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let link = upload(&hub, &session());
    answer_attach(&fake);
    let mut events = hub.events();
    hub.prompt(with_file("Summarise this", &link), Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;

    let again = hub
        .prompt(with_file("And again", &link), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(again.reason(), Some("uploadGone"));
    assert_eq!(count(&fake, "file.attach"), 1);
}

#[tokio::test]
async fn another_session_s_upload_is_refused_before_anything_is_sent() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let link = upload(&hub, "another-session");
    let before = fake.requests().len();

    let refused = hub
        .prompt(with_file("Summarise this", &link), Withdrawal::never())
        .await
        .expect_err("refused");

    assert_eq!(refused.reason(), Some("uploadGone"));
    assert_eq!(fake.requests().len(), before);
}

#[tokio::test]
async fn a_refused_attach_refuses_the_prompt_and_submits_nothing() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    let link = upload(&hub, &session());
    fake.answer_next("file.attach", Err((5028, "invalid data_url payload")));

    let refused = hub
        .prompt(with_file("Summarise this", &link), Withdrawal::never())
        .await;

    assert!(refused.is_err());
    assert_eq!(count(&fake, "prompt.submit"), 0);
}
