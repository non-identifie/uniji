use serde_json::{Value, json};
use uniji_protocol::entry::EntryBody;

use super::event;
use super::tests::{body_text, event_of, folded, folded_as, translated};
use crate::gateway::GatewayEvent;

/// The refusal of a turn whose chat lost its folder, as Hermes 1.1.2's gateway sent it.
const REFUSED: &str = "⚠️ This chat's working folder no longer exists (/w/chat), so your message was not run. Recreate the folder, or move the chat to another one (`/worktree new` in the CLI, Move to project in the desktop app), then send your message again.\n\nYour request was not processed. Send it again if you still want me to carry it out.";

const PROVIDER_REASON: &str = "custom rejected this request as malformed, so the model didn't answer.\n\nProvider said: HTTP 400: mock refuses this request";

/// What a turn fails with after `frames`, and the text its agent messages hold.
async fn failure(frames: &[(&str, Value)]) -> (String, String) {
    let events: Vec<GatewayEvent> = frames
        .iter()
        .map(|(kind, payload)| event_of(kind, payload.clone()))
        .collect();
    let entries = folded(translated(&events)).await;
    assert!(matches!(
        &entries.last().expect("entries").body,
        EntryBody::TurnEnd(end) if end.stop_reason == "error"
    ));
    let errors: Vec<_> = entries
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Error(error) => Some(error.message.clone()),
            _ => None,
        })
        .collect();
    let said = entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .map(body_text)
        .collect();
    assert_eq!(errors.len(), 1, "{errors:?}");
    (errors[0].clone(), said)
}

#[tokio::test]
async fn a_refused_turn_fails_with_the_text_hermes_sent() {
    let refusal = json!({
        "text": REFUSED,
        "content": REFUSED,
        "admission_id": "0584373bba4f4ac79647e9b4f8e8ab08",
        "outcome": "failed",
        "status": "error",
        "error_surface": {
            "layer": "gateway", "code": "workspace_unavailable", "retryable": false
        },
    });

    let (failure, said) =
        failure(&[("message.start", json!({})), ("message.complete", refusal)]).await;

    assert_eq!(failure, REFUSED);
    assert_eq!(said, "");
}

#[tokio::test]
async fn a_failure_naming_its_error_shows_that_and_one_naming_nothing_the_fixed_line() {
    let named = json!({"status": "error", "error": "the model failed", "text": "Half"});
    let silent = json!({"status": "error", "text": ""});

    let (named, _) = failure(&[("message.complete", named)]).await;
    let (silent, _) = failure(&[("message.complete", silent)]).await;

    assert_eq!(named, "the model failed");
    assert_eq!(silent, "Hermes ended the turn on an error");
}

#[tokio::test]
async fn a_failure_leaves_out_the_reply_already_streamed() {
    let delta = |text: &str| ("message.delta", json!({ "text": text }));
    let failed = |text: String| ("message.complete", json!({"status": "error", "text": text}));
    let half = "The first half of an answer";

    let after_a_reply =
        failure(&[delta(half), failed(format!("{half}\n\n{PROVIDER_REASON}"))]).await;
    let after_two = failure(&[
        delta(half),
        delta("ready"),
        failed(format!("{half}\nready\n\n{PROVIDER_REASON}")),
    ])
    .await;
    let after_a_call = failure(&[
        delta("Let me look."),
        (
            "tool.start",
            json!({"tool_id": "t1", "name": "terminal", "args": {"command": "ls"}}),
        ),
        delta(half),
        failed(format!("{half}\n\n{PROVIDER_REASON}")),
    ])
    .await;
    let unrelated = failure(&[delta(half), failed(PROVIDER_REASON.into())]).await;
    let nothing_new = failure(&[delta(half), failed(half.into())]).await;

    assert_eq!(after_a_reply, (PROVIDER_REASON.into(), half.into()));
    assert_eq!(after_two.0, PROVIDER_REASON);
    assert_eq!(after_a_call.0, PROVIDER_REASON);
    assert_eq!(unrelated.0, PROVIDER_REASON);
    assert_eq!(nothing_new.0, "Hermes ended the turn on an error");
}

#[tokio::test]
async fn a_failure_after_a_resume_leaves_out_what_streamed_since() {
    let half = "The first half";
    let failed = json!({"status": "error", "text": format!("{half}\n\n{PROVIDER_REASON}")});
    let frames = [
        ("message.delta", json!({"text": "Let me look."}), false),
        ("message.delta", json!({ "text": half }), true),
        ("message.complete", failed, true),
    ];
    let items = frames
        .into_iter()
        .flat_map(|(kind, payload, live)| {
            event(&event_of(kind, payload), "s1")
                .into_iter()
                .map(move |item| (None, item, live))
        })
        .collect();

    let entries = folded_as(items).await;

    assert!(entries.iter().any(|entry| matches!(
        &entry.body,
        EntryBody::Error(error) if error.message == PROVIDER_REASON
    )));
}
