//! What a followed chat says beside its transcript: notices, typed failures, compactions, slash
//! commands, the context window and prompt suggestions.

use serde_json::{Value, json};
use uniji_orca::testing::FakeOrca;
use uniji_protocol::event::Event;
use uniji_protocol::session::{ListSessionsRequest, ResumeSessionRequest};
use uniji_protocol::session_options::SessionOptionsRequest;
use uniji_server::backend::{Backend as _, LiveEvents};

use crate::common::{
    bodies, connected, heard, message, opened, pairs, read, session_id, turn, until_read,
};

fn status(id: &str, body: Value) -> Value {
    let mut body = body;
    body["kind"] = "status".into();
    json!({"itemId": id, "body": body})
}

fn notice(event: &Event) -> Option<(String, String)> {
    let Event::SessionNotice(sent) = event else {
        return None;
    };
    let notice = serde_json::to_value(&sent.notice).expect("serialises");
    Some((
        notice["severity"].as_str().unwrap_or_default().to_string(),
        notice["title"].as_str().unwrap_or_default().to_string(),
    ))
}

async fn next_notice(events: &mut LiveEvents) -> (String, String) {
    let heard = heard(events, |event| notice(event).is_some()).await;
    notice(&heard).expect("a notice")
}

fn said(severity: &str, title: &str) -> (String, String) {
    (severity.to_string(), title.to_string())
}

#[tokio::test]
async fn status_rows_show_as_notices_typed_failures_and_compactions() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Hi"),
            status(
                "compact",
                json!({"text": "Context compacted", "presentation": "compaction",
                    "compaction": {"tokensBefore": 9000, "tokensAfter": 100}}),
            ),
            status(
                "signin",
                json!({"text": "Sign in to Claude", "tone": "error", "failure":
                    {"kind": "notSignedIn", "detail": {"text": "No key", "audience": "person"}}}),
            ),
            status(
                "limit",
                json!({"text": "Limit reached", "tone": "error", "failure":
                    {"kind": "usageLimitReached", "usageLimit": {"resetsAt": 1_800_000_000_000_u64},
                     "detail": {"text": "exit 1", "audience": "log"}}}),
            ),
            status(
                "note",
                json!({"text": "Model switched", "presentation": "model-switched"}),
            ),
            status(
                "empty",
                json!({"text": "", "presentation": "history-catch-up"}),
            ),
        ],
    );
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;

    let opened = opened(&hub).await;

    assert_eq!(
        read(&opened),
        pairs(&[
            ("user_message", "Hi"),
            ("compaction_update", ""),
            ("_sh.uniji/error", "Sign in to Claude"),
            ("_sh.uniji/error", "Limit reached"),
        ])
    );
    let bodies = bodies(&opened);
    assert_eq!(bodies[1]["compactionId"], "compact");
    assert_eq!(bodies[1]["status"], "completed");
    assert_eq!(bodies[2]["code"], "session_failure");
    assert_eq!(
        bodies[2]["failure"],
        json!({"category": "access", "reason": "notSignedIn", "details": "No key",
            "actions": ["login"]})
    );
    assert_eq!(
        bodies[3]["failure"],
        json!({"category": "limit", "reason": "usageLimitReached", "actions": [],
            "resetsAt": 1_800_000_000_000_u64})
    );

    fake.write(
        &session_id(),
        vec![status("w", json!({"text": "Careful", "tone": "warning"}))],
    );
    assert_eq!(next_notice(&mut events).await, said("warning", "Careful"));
    fake.write(
        &session_id(),
        vec![status(
            "retry",
            json!({"text": "Retrying", "tone": "warning", "failure": {"kind": "providerRetrying"}}),
        )],
    );
    assert_eq!(next_notice(&mut events).await, said("warning", "Retrying"));
    fake.write(
        &session_id(),
        vec![status(
            "restored",
            json!({"text": "Restored", "tone": "warning",
                "failure": {"kind": "sessionRestoredWithHistory"}}),
        )],
    );
    assert_eq!(next_notice(&mut events).await, said("warning", "Restored"));
    assert_eq!(read(&crate::common::opened(&hub).await).len(), 4);
}

#[tokio::test]
async fn an_unknown_failure_kind_and_presentation_keep_their_text() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Hi")]);
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    opened(&hub).await;

    fake.write(
        &session_id(),
        vec![
            status(
                "f",
                json!({"text": "Something new broke", "failure": {"kind": "quantumFlux"}}),
            ),
            status(
                "p",
                json!({"text": "Something new said", "presentation": "hologram"}),
            ),
        ],
    );

    assert_eq!(
        next_notice(&mut events).await,
        said("info", "Something new said")
    );
    let opened = until_read(
        &hub,
        &[
            ("user_message", "Hi"),
            ("_sh.uniji/error", "Something new broke"),
        ],
    )
    .await;
    assert_eq!(
        bodies(&opened)[1]["failure"],
        json!({"category": "unknown", "reason": "quantumFlux", "actions": []})
    );
}

#[tokio::test]
async fn a_notice_is_said_once_across_a_resume_and_a_reset() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![status("old", json!({"text": "Before the open"}))],
    );
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    opened(&hub).await;

    fake.write(&session_id(), vec![status("a", json!({"text": "First"}))]);
    assert_eq!(next_notice(&mut events).await, said("info", "First"));

    fake.drop_connections();
    fake.write_unseen(
        &session_id(),
        vec![
            status("a", json!({"text": "First"})),
            status("b", json!({"text": "While away"})),
        ],
    );
    assert_eq!(next_notice(&mut events).await, said("info", "While away"));

    fake.new_epoch(&session_id());
    fake.drop_connections();
    heard(&mut events, |event| {
        matches!(event, Event::TranscriptReplaced(_))
    })
    .await;
    fake.write(
        &session_id(),
        vec![
            status("b", json!({"text": "While away"})),
            status("c", json!({"text": "After the reset"})),
        ],
    );
    assert_eq!(
        next_notice(&mut events).await,
        said("info", "After the reset")
    );
}
fn commands(event: &Event) -> Option<Vec<String>> {
    let Event::SessionCommandsChanged(changed) = event else {
        return None;
    };
    Some(names(
        &serde_json::to_value(&changed.update).expect("serialises")["availableCommands"],
    ))
}

fn names(listed: &Value) -> Vec<String> {
    listed
        .as_array()
        .into_iter()
        .flatten()
        .map(|command| command["name"].as_str().unwrap_or_default().to_string())
        .collect()
}

async fn next_commands(events: &mut LiveEvents) -> Vec<String> {
    let heard = heard(events, |event| commands(event).is_some()).await;
    commands(&heard).expect("commands")
}

#[tokio::test]
async fn commands_reach_open_resume_and_a_change() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Hi")]);
    fake.frame_fields(
        &session_id(),
        json!({"commands": [
            {"name": "review", "kind": "command", "description": "Review", "argumentHint": "<pr>"},
            {"name": "review", "kind": "skill"},
            {"name": "mail", "kind": "command", "unavailableReason": "needs sign-in"},
        ]}),
    );
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;

    let open = serde_json::to_value(opened(&hub).await.available_commands).unwrap();
    assert_eq!(names(&open), ["review"]);
    assert_eq!(open[0]["description"], "Review");
    assert_eq!(open[0]["input"]["hint"], "<pr>");
    let resumed = hub
        .resume(
            serde_json::from_value::<ResumeSessionRequest>(json!({"sessionId": session_id()}))
                .expect("a resume"),
        )
        .await
        .expect("resumes");
    assert_eq!(names(&resumed["availableCommands"]), ["review"]);
    let asked = hub
        .session_options(SessionOptionsRequest {
            session_id: Some(session_id()),
            ..SessionOptionsRequest::default()
        })
        .await
        .expect("reads its options");
    assert_eq!(names(&asked["availableCommands"]), ["review"]);
    assert_eq!(next_commands(&mut events).await, ["review"]);

    fake.send_fields(&session_id(), json!({"commands": null}));
    assert_eq!(next_commands(&mut events).await, Vec::<String>::new());

    fake.commands(
        &session_id(),
        json!({"commands": [{"name": "asked", "kind": "command"}]}),
    );
    fake.send_fields(&session_id(), json!({"commandsChanged": true}));
    assert_eq!(next_commands(&mut events).await, ["asked"]);

    fake.commands(&session_id(), json!({"commandsPending": true}));
    fake.send_fields(&session_id(), json!({"commandsChanged": true}));
    fake.send_fields(&session_id(), json!({}));
    fake.frame_fields(
        &session_id(),
        json!({"commands": [{"name": "back", "kind": "command"}]}),
    );
    fake.drop_connections();
    assert_eq!(next_commands(&mut events).await, ["back"]);
}
fn report(used: u64, at: u64) -> Value {
    json!({"used": {"kind": "report", "usedTokens": used, "windowTokens": 200_000,
        "capturedAt": at}})
}

fn estimate(input: u64, at: u64) -> Value {
    json!({"used": {"kind": "estimate", "capturedAt": at, "usage": {"inputTokens": input,
        "cacheCreationInputTokens": 10, "cacheReadInputTokens": 20, "outputTokens": 999}}})
}

fn measured_turn(id: &str, usage: &Value) -> Value {
    let mut item = turn(id, "completed");
    item["body"]["contextUsage"] = usage.clone();
    item
}

async fn next_usage(events: &mut LiveEvents) -> (u64, u64) {
    let heard = heard(events, |event| {
        matches!(event, Event::SessionUsageChanged(_))
    })
    .await;
    let Event::SessionUsageChanged(changed) = heard else {
        unreachable!("picked a usage change");
    };
    (changed.usage.used, changed.usage.size)
}

#[tokio::test]
async fn the_context_window_follows_turns_options_and_the_live_reading() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Hi"),
            measured_turn("t1", &report(1000, 10)),
        ],
    );
    fake.options(
        &session_id(),
        json!({"models": [], "current": {}, "contextUsage": {"current":
            {"window": {"tokens": 100_000, "capturedAt": 5}}}}),
    );
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    opened(&hub).await;
    assert_eq!(next_usage(&mut events).await, (1000, 200_000));

    fake.send_fields(&session_id(), json!({"contextUsage": estimate(5000, 20)}));
    assert_eq!(next_usage(&mut events).await, (5030, 100_000));
    let listed = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    assert_eq!(
        listed["sessions"][0]["_meta"]["sh.uniji/session"]["usage"]["used"],
        5030
    );

    fake.send_fields(&session_id(), json!({"contextUsage": null}));
    assert_eq!(next_usage(&mut events).await, (1000, 200_000));

    fake.send_fields(
        &session_id(),
        json!({"contextUsage": {"used": {"kind": "percentage", "percentage": 25.0,
            "capturedAt": 30}}}),
    );
    assert_eq!(next_usage(&mut events).await, (25_000, 100_000));

    fake.drop_connections();
    fake.write_unseen(&session_id(), vec![measured_turn("t2", &report(7000, 40))]);
    assert_eq!(next_usage(&mut events).await, (7000, 200_000));
}
#[tokio::test]
async fn facts_from_before_a_context_clear_are_dropped() {
    let fake = FakeOrca::start().await;
    fake.journal(
        &session_id(),
        vec![
            message("u1", "user", "Hi"),
            measured_turn("t1", &report(1000, 10)),
            status(
                "clear",
                json!({"text": "Context cleared", "contextClear":
                    {"operationId": "c1", "afterFence": 1, "clearedAt": 15}}),
            ),
        ],
    );
    fake.options(
        &session_id(),
        json!({"models": [], "current": {}, "contextUsage": {"current": report(900, 12)}}),
    );
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    opened(&hub).await;

    let mut after = measured_turn("t2", &estimate(500, 30));
    after["body"]["contextUsage"]["window"] = json!({"tokens": 50_000, "capturedAt": 30});
    fake.write(&session_id(), vec![after]);

    assert_eq!(next_usage(&mut events).await, (530, 50_000));
}

fn suggestions(event: &Event) -> Option<Vec<String>> {
    let Event::SessionPromptSuggestionsUpdate(sent) = event else {
        return None;
    };
    let sent = serde_json::to_value(&sent.suggestions).expect("serialises");
    Some(texts(&sent))
}

fn texts(listed: &Value) -> Vec<String> {
    listed
        .as_array()
        .into_iter()
        .flatten()
        .map(|one| {
            one["prompt"][0]["text"]
                .as_str()
                .unwrap_or_default()
                .to_string()
        })
        .collect()
}

async fn next_suggestions(events: &mut LiveEvents) -> Vec<String> {
    let heard = heard(events, |event| suggestions(event).is_some()).await;
    suggestions(&heard).expect("suggestions")
}

fn suggested(text: &str) -> Value {
    json!({"promptSuggestion": {"id": text, "text": text}})
}

#[tokio::test]
async fn a_prompt_suggestion_is_asked_for_shown_and_cleared() {
    let fake = FakeOrca::start().await;
    fake.journal(&session_id(), vec![message("u1", "user", "Fix it")]);
    let hub = connected(&fake).await;
    let mut events = hub.greet().await;
    opened(&hub).await;
    assert_eq!(
        fake.requests("agentSession.subscribe")[0]["capabilities"],
        json!({"promptSuggestions": 1})
    );

    fake.send_fields(&session_id(), suggested("Run the tests"));
    assert_eq!(next_suggestions(&mut events).await, ["Run the tests"]);
    let held = serde_json::to_value(opened(&hub).await.prompt_suggestions).unwrap();
    assert_eq!(texts(&held), ["Run the tests"]);

    fake.write(&session_id(), vec![turn("t1", "running")]);
    assert_eq!(next_suggestions(&mut events).await, Vec::<String>::new());
    assert_eq!(opened(&hub).await.prompt_suggestions, Vec::new());
    fake.write(&session_id(), vec![turn("t1", "completed")]);

    fake.send_fields(&session_id(), suggested("Ship it"));
    assert_eq!(next_suggestions(&mut events).await, ["Ship it"]);
    fake.send_fields(&session_id(), suggested("Fix it"));
    assert_eq!(next_suggestions(&mut events).await, Vec::<String>::new());
    fake.send_fields(&session_id(), suggested("Ship it"));
    assert_eq!(next_suggestions(&mut events).await, ["Ship it"]);
    fake.send_fields(&session_id(), json!({"promptSuggestion": null}));
    assert_eq!(next_suggestions(&mut events).await, Vec::<String>::new());

    fake.frame_fields(&session_id(), suggested("Restated"));
    fake.drop_connections();
    assert_eq!(next_suggestions(&mut events).await, ["Restated"]);
}
