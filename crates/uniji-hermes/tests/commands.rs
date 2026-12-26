//! Hermes' slash commands: offered from `commands.catalog`, refreshed on `skills.changed`, and
//! run through `slash.exec`.

use crate::common;

use serde_json::{Value, json};
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::event::Event;
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_server::backend::Withdrawal;

use common::{connected, opened, runtime, sent, session, spawn_prompt, until, until_turn_end};

fn catalog(skill: &str) -> Value {
    json!({
        "pairs": [
            ["/compress", "Compress the context"],
            ["/resume", "Resume a session"],
            ["/mouse", "Set mouse tracking"],
            [format!("/{skill}"), "A skill"]
        ],
        "commands": {
            "/compress": {"argument_mode": "text", "desktop": null},
            "/resume": {"argument_mode": null, "desktop": "terminal"}
        },
        "canon": {"/compress": "/compress", "/cmp": "/compress", "/resume": "/resume"},
        "categories": [
            {"name": "Session", "pairs": [["/compress", "Compress the context"]]},
            {"name": "TUI", "pairs": [["/mouse", "Set mouse tracking"]]}
        ],
        "sub": {},
        "skills": {format!("/{skill}"): {"usage": 0, "origin": "local"}}
    })
}

fn names(commands: &[v2::AvailableCommand]) -> Vec<String> {
    commands
        .iter()
        .map(|command| {
            serde_json::to_value(command).expect("serialises")["name"]
                .as_str()
                .expect("a name")
                .to_string()
        })
        .collect()
}

async fn prompted(
    hub: &uniji_hermes::Hub,
    text: &str,
) -> Vec<uniji_protocol::entry::TranscriptEntry> {
    let mut events = hub.events();
    hub.prompt(PromptRequest::text(session(), text), Withdrawal::never())
        .await
        .expect("accepted");
    until_turn_end(&mut events).await;
    opened(hub).await.transcript
}

#[tokio::test]
async fn an_opened_session_offers_the_commands_an_app_can_run() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));

    let opened = opened(&hub).await;

    assert_eq!(names(&opened.available_commands), ["compress", "work"]);
    assert_eq!(
        sent(&fake, "commands.catalog"),
        [json!({"session_id": runtime()})]
    );
}

#[tokio::test]
async fn a_catalog_hermes_does_not_serve_offers_nothing() {
    let (_fake, hub) = connected().await;

    let opened = opened(&hub).await;

    assert_eq!(names(&opened.available_commands), [] as [String; 0]);
}

#[tokio::test]
async fn moved_skills_change_the_session_s_commands() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;
    let mut events = hub.events();
    fake.answer_next("commands.catalog", Ok(catalog("review")));

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "skills.changed", "payload": {}
    }}));

    let changed = until(&mut events, |event| match event {
        Event::SessionCommandsChanged(changed) => Some(changed.clone()),
        _ => None,
    })
    .await;
    assert_eq!(changed.session_id, session());
    assert_eq!(
        names(&changed.update.available_commands),
        ["compress", "review"]
    );
    assert_eq!(
        names(&opened(&hub).await.available_commands),
        ["compress", "review"]
    );
}

#[tokio::test]
async fn a_picked_command_runs_on_hermes_and_its_output_is_the_reply() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;
    fake.answer_next(
        "slash.exec",
        Ok(json!({"output": "Compressed 40 messages."})),
    );

    let transcript = prompted(&hub, "/compress keep the plan").await;

    assert_eq!(
        sent(&fake, "slash.exec"),
        [json!({"session_id": runtime(), "command": "/compress keep the plan"})]
    );
    assert_eq!(sent(&fake, "prompt.submit"), [] as [Value; 0]);
    let [user, agent, end] = &transcript[transcript.len() - 3..] else {
        panic!("expected a turn at the end");
    };
    assert_eq!(user.body.text().as_deref(), Some("/compress keep the plan"));
    assert_eq!(
        agent.body.text().as_deref(),
        Some("Compressed 40 messages.")
    );
    assert!(matches!(end.body, EntryBody::TurnEnd(_)));
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn an_alias_runs_its_target_with_the_same_arguments() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;
    fake.answer_next(
        "slash.exec",
        Ok(json!({"type": "alias", "target": "compress"})),
    );
    fake.answer_next("slash.exec", Ok(json!({"type": "exec", "output": "done"})));

    let transcript = prompted(&hub, "/cmp now").await;

    let commands: Vec<Value> = sent(&fake, "slash.exec")
        .into_iter()
        .map(|params| params["command"].clone())
        .collect();
    assert_eq!(commands, [json!("/cmp now"), json!("/compress now")]);
    let reply = &transcript[transcript.len() - 2];
    assert_eq!(reply.body.text().as_deref(), Some("done"));
}

#[tokio::test]
async fn a_skill_is_submitted_as_hermes_expands_it_and_shown_as_typed() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    let before = opened(&hub).await.transcript.len();
    fake.answer_next(
        "slash.exec",
        Err((4018, "skill command: use command.dispatch for /work")),
    );
    fake.answer_next(
        "command.dispatch",
        Ok(
            json!({"type": "skill", "name": "work", "message": "[the work skill] fix the leak",
                  "display": "/work fix the leak"}),
        ),
    );

    let transcript = prompted(&hub, "/work fix the leak").await;

    assert_eq!(
        sent(&fake, "command.dispatch"),
        [json!({"session_id": runtime(), "name": "work", "arg": "fix the leak"})]
    );
    let submitted = sent(&fake, "prompt.submit");
    assert_eq!(submitted.len(), 1);
    assert_eq!(submitted[0]["text"], "[the work skill] fix the leak");
    let users = common::user_messages(&transcript[before..]);
    assert_eq!(
        users.first().and_then(|user| user.body.text()).as_deref(),
        Some("/work fix the leak")
    );
}

#[tokio::test]
async fn a_skill_typed_alone_is_dispatched_with_an_empty_arg() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;
    fake.answer_next(
        "slash.exec",
        Err((4018, "skill command: use command.dispatch for /work")),
    );
    fake.answer_next(
        "command.dispatch",
        Ok(
            json!({"type": "skill", "name": "work", "message": "[the work skill]",
                  "display": "/work"}),
        ),
    );

    prompted(&hub, "/work").await;

    assert_eq!(
        sent(&fake, "command.dispatch"),
        [json!({"session_id": runtime(), "name": "work", "arg": ""})]
    );
    assert_eq!(sent(&fake, "prompt.submit")[0]["text"], "[the work skill]");
}

#[tokio::test]
async fn a_slash_that_names_no_command_is_a_prompt() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;

    prompted(&hub, "/resume is not offered here").await;

    assert_eq!(sent(&fake, "slash.exec"), [] as [Value; 0]);
    assert_eq!(sent(&fake, "prompt.submit").len(), 1);
}

#[tokio::test]
async fn a_refusal_both_calls_share_is_slash_exec_s() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;
    fake.answer_next(
        "slash.exec",
        Err((4018, "quick command failed with exit code 2")),
    );
    fake.answer_next(
        "command.dispatch",
        Err((4018, "not a quick/plugin/bundle/skill command: compress")),
    );

    let refused = hub
        .prompt(
            PromptRequest::text(session(), "/compress"),
            Withdrawal::never(),
        )
        .await
        .expect_err("refused");

    assert!(
        refused.message.contains("exit code 2"),
        "{}",
        refused.message
    );
    assert_eq!(
        opened(&hub).await.state,
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn a_prompt_sent_while_a_command_runs_starts_after_its_turn() {
    let (fake, hub) = connected().await;
    fake.answer_next("commands.catalog", Ok(catalog("work")));
    opened(&hub).await;
    fake.answer_next("slash.exec", Ok(json!({"output": "Compressed."})));
    fake.delay("slash.exec");
    let mut events = hub.events();

    let command = spawn_prompt(&hub, "/compress", Withdrawal::never());
    common::seen(&fake, "slash.exec", 1).await;
    let prompt = spawn_prompt(&hub, "hello", Withdrawal::never());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(sent(&fake, "prompt.submit"), [] as [Value; 0]);

    fake.release("slash.exec");
    command.await.expect("joins").expect("accepted");
    prompt.await.expect("joins").expect("accepted");
    until_turn_end(&mut events).await;
    until_turn_end(&mut events).await;

    let transcript = opened(&hub).await.transcript;
    let texts: Vec<Option<String>> = transcript
        .iter()
        .map(|entry| match entry.body {
            EntryBody::UserMessage(_) | EntryBody::AgentMessage(_) => entry.body.text(),
            EntryBody::TurnEnd(_) => Some("<end>".into()),
            _ => None,
        })
        .collect();
    let at = texts
        .iter()
        .position(|text| text.as_deref() == Some("/compress"))
        .expect("the command's prompt");
    assert_eq!(
        texts[at..at + 4],
        [
            Some("/compress".into()),
            Some("Compressed.".into()),
            Some("<end>".into()),
            Some("hello".into())
        ]
    );
}
