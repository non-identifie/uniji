//! The references to other systems a prompt and a reply are marked with.

use serde_json::json;
use uniji_hermes::Hub;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::external_link::message_external_links;

use crate::common::{self, connected, event_frame, opened};
use crate::files::resumed_with;

const RUN: &str = "https://github.com/acme/app/actions/runs/42";
const ASKED: &str = "Look at https://github.com/acme/app/issues/7, please";

/// The labels the last prompt and the last reply carry.
async fn marked(hub: &Hub) -> Vec<Vec<String>> {
    let held = opened(hub).await.transcript;
    let last = |kind: fn(&EntryBody) -> bool| {
        let body = held
            .iter()
            .map(|entry| &entry.body)
            .rfind(|body| kind(body));
        message_external_links(body.expect("a message"))
            .into_iter()
            .map(|link| link.label)
            .collect()
    };
    vec![
        last(|body| matches!(body, EntryBody::UserMessage(_))),
        last(|body| matches!(body, EntryBody::AgentMessage(_))),
    ]
}

#[tokio::test]
async fn a_live_turn_marks_the_references_of_its_prompt_and_its_reply() {
    for status in ["complete", "error"] {
        let (fake, hub) = connected().await;
        opened(&hub).await;
        fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
        let mut events = hub.events();
        common::prompt(&hub, ASKED).await;
        fake.push(event_frame("message.start", &json!({}), 1));
        fake.push(event_frame("message.delta", &json!({"text": RUN}), 2));
        let complete = json!({"status": status, "text": RUN, "error": "the model failed"});
        fake.push(event_frame("message.complete", &complete, 3));
        common::until_turn_end(&mut events).await;

        assert_eq!(marked(&hub).await, [["app#7"], ["app · run"]], "{status}");
    }
}

#[tokio::test]
async fn a_turn_hermes_reclaims_marks_its_reply_before_its_end() {
    let (fake, hub) = connected().await;
    opened(&hub).await;
    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    let mut events = hub.events();
    common::prompt(&hub, ASKED).await;
    fake.push(event_frame("message.start", &json!({}), 1));
    fake.push(event_frame("message.delta", &json!({"text": RUN}), 2));
    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.reclaimed", "session_id": "",
        "payload": {"session_id": common::runtime(), "stored_session_id": common::session(),
                    "reason": "idle_timeout"}
    }}));

    let heard = common::until_turn_end(&mut events).await;

    let heard = format!("{heard:?}");
    assert!(heard.contains("app · run"), "{heard}");
}

#[tokio::test]
async fn a_session_read_back_from_hermes_marks_its_prompts_and_its_replies() {
    let (fake, hub) = connected().await;
    fake.answer_next(
        "session.resume",
        Ok(resumed_with(&[
            json!({"role": "user", "text": ASKED, "row_id": 9001}),
            json!({"role": "assistant", "text": RUN, "row_id": 9002}),
        ])),
    );

    assert_eq!(marked(&hub).await, [["app#7"], ["app · run"]]);
}
