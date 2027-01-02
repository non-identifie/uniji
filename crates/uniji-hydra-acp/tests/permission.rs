//! hydra's permission requests, error codes and absences through the
//! translator, against a scripted hydra.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::Hub;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::initialize::InitializeResponse;
use uniji_protocol::permission::{PermissionRequestedNotification, RespondPermissionRequest};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt};
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_server::backend::Emitted;
use uniji_server::snapshot::SnapshotHold;
use uniji_server::testing::ServedClient;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";
const CALL: &str = "call-ls";

async fn connected() -> (FakeHydra, Arc<Hub>) {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    (hydra, hub)
}

async fn open(hub: &Hub) -> OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("a session/open result")
}

async fn next(events: &mut broadcast::Receiver<Emitted>, wanted: fn(&Event) -> bool) -> Event {
    loop {
        let (event, _) = tokio::time::timeout(Duration::from_secs(5), events.recv())
            .await
            .expect("an event")
            .expect("received");
        if wanted(&event) {
            return event;
        }
    }
}

async fn asked(hydra: &FakeHydra, hub: &Hub) -> PermissionRequestedNotification {
    let mut events = hub.events();
    hydra.ask_permission(SESSION, CALL);
    let Event::PermissionRequested(asked) = next(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_))
    })
    .await
    else {
        unreachable!("filtered to permission requests");
    };
    asked
}

fn selected(permission_id: &str, option_id: &str) -> RespondPermissionRequest {
    serde_json::from_value(json!({
        "permissionId": permission_id,
        "outcome": {"outcome": "selected", "optionId": option_id},
    }))
    .expect("a _sh.uniji/permission/respond")
}

fn decided(opened: &OpenSessionResponse) -> Option<v2::RequestPermissionOutcome> {
    opened
        .transcript
        .iter()
        .rev()
        .find_map(|entry| match &entry.body {
            EntryBody::Permission(body) => Some(body.outcome.clone()),
            _ => None,
        })?
}

#[tokio::test]
async fn hydras_permission_request_reaches_a_uniji_client_and_the_answer_goes_back() {
    let (hydra, hub) = connected().await;
    open(&hub).await;

    let asked = asked(&hydra, &hub).await;
    assert_eq!(asked.title, "Run ls");
    assert_eq!(asked.options.len(), 2);
    assert_eq!(
        uniji_server::question_id::minted(&asked.session_id, &asked.permission_id),
        Some("hydra-permission-1"),
        "docs/protocol/permissions.md § A question's id"
    );
    let held = open(&hub).await;
    assert_eq!(held.pending_permissions, vec![asked.clone()]);
    assert_eq!(held.state, uniji_protocol::session::SessionState::Idle);

    let mut events = hub.events();
    hub.respond_permission(selected(&asked.permission_id, "allow_once"))
        .await
        .expect("answered");

    next(&mut events, |event| {
        matches!(event, Event::PermissionResolved(_))
    })
    .await;
    let answered = tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.answers().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(answered.is_ok(), "hydra never heard the answer");
    let answers = hydra.answers();
    assert_eq!(
        answers.last().map(|answer| answer["result"].clone()),
        Some(json!({"outcome": {"outcome": "selected", "optionId": "allow_once"}}))
    );
    let opened = open(&hub).await;
    assert_eq!(opened.pending_permissions.len(), 0);
    assert!(decided(&opened).is_some(), "the entry records the decision");
}

#[tokio::test]
async fn a_dismiss_goes_back_to_hydra_as_cancelled() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let asked = asked(&hydra, &hub).await;

    hub.respond_permission(
        serde_json::from_value(json!({
            "permissionId": asked.permission_id,
            "outcome": {"outcome": "cancelled"},
        }))
        .expect("a _sh.uniji/permission/respond"),
    )
    .await
    .expect("dismissed");

    let answered = tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.answers().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(answered.is_ok(), "hydra never heard the dismiss");
    assert_eq!(
        hydra
            .answers()
            .last()
            .map(|answer| answer["result"].clone()),
        Some(json!({"outcome": {"outcome": "cancelled"}}))
    );
    let opened = open(&hub).await;
    assert_eq!(opened.pending_permissions.len(), 0);
    assert_eq!(
        decided(&opened),
        Some(v2::RequestPermissionOutcome::Cancelled(
            v2::CancelledPermissionOutcome::new()
        ))
    );
}

#[tokio::test]
async fn another_clients_answer_withdraws_the_ask() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let asked = asked(&hydra, &hub).await;
    let mut events = hub.events();

    hydra.resolve_elsewhere(SESSION, CALL, "reject_once");

    let Event::PermissionResolved(resolved) = next(&mut events, |event| {
        matches!(event, Event::PermissionResolved(_))
    })
    .await
    else {
        unreachable!("filtered to resolutions");
    };
    assert_eq!(resolved.permission_id, asked.permission_id);
    assert_eq!(open(&hub).await.pending_permissions.len(), 0);
    let late = hub
        .respond_permission(selected(&asked.permission_id, "allow_once"))
        .await
        .expect_err("withdrawn");
    assert_eq!(late.code, error_code::UNKNOWN_PERMISSION);
    assert_eq!(
        late.data,
        Some(json!({"outcome": {"outcome": "selected", "optionId": "reject_once"}}))
    );
    assert!(hydra.answers().is_empty(), "{:?}", hydra.answers());
}

/// `docs/protocol/permissions.md` § The life of a request
#[tokio::test]
async fn the_resolution_goes_out_before_the_entry_holds_it() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let asked = asked(&hydra, &hub).await;
    let mut events = hub.events();
    hub.respond_permission(selected(&asked.permission_id, "allow_once"))
        .await
        .expect("answered");

    let mut heard = Vec::new();
    while let Ok((event, _)) = events.try_recv() {
        match event {
            Event::PermissionResolved(_) => heard.push("resolved"),
            Event::TranscriptUpdate(_) => heard.push("patch"),
            _ => {}
        }
    }
    assert_eq!(heard, ["resolved", "patch"]);
}

/// hydra raises what still waits again, so the request its lost link carried is over.
#[tokio::test]
async fn a_lost_link_resolves_the_ask_as_cancelled() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let asked = asked(&hydra, &hub).await;
    let mut events = hub.events();

    hydra.drop_connections();

    let Event::PermissionResolved(resolved) = next(&mut events, |event| {
        matches!(event, Event::PermissionResolved(_))
    })
    .await
    else {
        unreachable!("filtered to resolutions");
    };
    assert_eq!(resolved.permission_id, asked.permission_id);
    assert_eq!(resolved.outcome, uniji_server::permission::cancelled());
}

#[tokio::test]
async fn hydras_error_codes_are_remapped_off_unijis() {
    let (hydra, hub) = connected().await;
    open(&hub).await;

    for (hydra_code, uniji_code) in [
        (-32001, error_code::RESOURCE_NOT_FOUND),
        (-32011, error_code::INVALID_PARAMS),
        (-32012, error_code::INVALID_PARAMS),
        (-32013, error_code::AGENT_UNAVAILABLE),
    ] {
        hydra.refuse_next_prompt(SESSION, hydra_code, "refused");
        let refused = hub
            .prompt(PromptRequest::text(SESSION, "no"))
            .await
            .expect_err("refused");
        assert_eq!(refused.code, uniji_code, "hydra's {hydra_code}");
    }
}

#[tokio::test]
async fn what_hydra_cannot_serve_is_absent_to_the_client() {
    let (_hydra, hub) = connected().await;
    let mut client = ServedClient::greeted(hub).await;

    let result: InitializeResponse =
        serde_json::from_value(client.greeting().clone()).expect("an initialize result");

    let declared = serde_json::to_value(&result.capabilities).unwrap_or_default()["_meta"].clone();
    for absent in ["sh.uniji/directories", "sh.uniji/accounts"] {
        assert!(declared.get(absent).is_none(), "{absent} is advertised");
    }
    for limited in ["sh.uniji/upload", "sh.uniji/fetch"] {
        assert_eq!(
            declared[limited],
            json!({"maxSize": 33_554_432}),
            "{limited}"
        );
    }
    for (verb, params) in [
        ("_sh.uniji/directory/list", json!({})),
        (
            "_sh.uniji/elicitation/respond",
            json!({"elicitationId": "e1", "response": {"action": "decline"}}),
        ),
    ] {
        let refused: Value = client.call(verb, params).await;
        assert_eq!(
            refused["error"]["code"],
            error_code::METHOD_NOT_FOUND,
            "{verb}"
        );
    }
}

/// `docs/protocol/permissions.md` § `_sh.uniji/permission/requested`: the request's
/// `_meta` reaches the push and the entry unchanged.
#[tokio::test]
async fn hydras_request_meta_is_relayed_unchanged() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let mut events = hub.events();
    let meta = json!({"vendor": {"trace": "t-1"}});
    hydra.ask_permission_with(SESSION, CALL, json!({"_meta": meta}));
    let Event::PermissionRequested(asked) = next(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_))
    })
    .await
    else {
        unreachable!("filtered to permission requests");
    };
    assert_eq!(asked.meta.map(Value::Object), Some(meta.clone()));
    let recorded = open(&hub)
        .await
        .transcript
        .iter()
        .find_map(|entry| match &entry.body {
            EntryBody::Permission(body) => body.meta.clone(),
            _ => None,
        });
    assert_eq!(recorded.map(Value::Object), Some(meta));
}

/// `docs/protocol/permissions.md` § `_sh.uniji/permission/requested`: ACP requires an
/// option, so a request offering none is answered `-32602` and not raised.
#[tokio::test]
async fn a_request_with_no_options_is_refused_unraised() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    let request_id = hydra.ask_permission_with(SESSION, CALL, json!({"options": []}));
    let answered = tokio::time::timeout(Duration::from_secs(5), async {
        while hydra.answers().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(answered.is_ok(), "hydra never heard the refusal");
    let answer = hydra.answers().last().cloned().expect("an answer");
    assert_eq!(answer["id"], request_id);
    assert_eq!(answer["error"]["code"], error_code::INVALID_PARAMS);
    let opened = open(&hub).await;
    assert_eq!(
        opened.pending_permissions,
        [] as [PermissionRequestedNotification; 0]
    );
    assert!(
        !opened
            .transcript
            .iter()
            .any(|entry| matches!(entry.body, EntryBody::Permission(_))),
        "nothing is recorded for a refused request"
    );
}

/// `docs/protocol/transcript.md` § Diffs: the subject's relative paths reach the
/// card absolute, and its diff as a patch.
#[tokio::test]
async fn a_subjects_relative_paths_reach_the_card_absolute() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.put_row(json!({
        "sessionId": SESSION, "agentId": "claude", "cwd": "/repo", "title": "",
        "status": "warm", "busy": false, "awaitingInput": false,
        "updatedAt": "2026-10-17T09:00:00.000Z",
    }));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    open(&hub).await;
    let mut events = hub.events();
    hydra.ask_permission_with(
        SESSION,
        CALL,
        json!({"toolCall": {
            "toolCallId": CALL, "title": "Edit", "kind": "edit",
            "content": [{"type": "diff", "path": "src/lib.rs", "oldText": "a\n", "newText": "b\n"}],
            "locations": [{"path": "src/lib.rs"}],
        }}),
    );
    let Event::PermissionRequested(asked) = next(&mut events, |event| {
        matches!(event, Event::PermissionRequested(_))
    })
    .await
    else {
        unreachable!("filtered to permission requests");
    };
    let subject = serde_json::to_value(&asked.subject).expect("encodes");
    let call = &subject["toolCall"];
    assert_eq!(call["locations"], json!([{"path": "/repo/src/lib.rs"}]));
    assert_eq!(call["content"][0]["changes"][0]["path"], "/repo/src/lib.rs");
    assert!(
        call["content"][0]["patch"]["text"]
            .as_str()
            .is_some_and(|patch| patch.starts_with("diff --git /repo/src/lib.rs")),
        "{call}"
    );
}

/// `docs/protocol/permissions.md` § The subject's call
#[tokio::test]
async fn a_requests_tool_call_creates_its_call_ahead_of_the_ask() {
    let (hydra, hub) = connected().await;
    open(&hub).await;

    asked(&hydra, &hub).await;

    let recorded: Vec<Value> = open(&hub)
        .await
        .transcript
        .iter()
        .map(|entry| {
            let body = serde_json::to_value(&entry.body).expect("a body");
            json!([body["sessionUpdate"], body["toolCallId"], body["title"]])
        })
        .collect();
    assert_eq!(
        recorded,
        [
            json!(["tool_call_update", CALL, "Run ls"]),
            json!(["_sh.uniji/permission", null, "Run ls"]),
        ]
    );
}

/// `docs/protocol/permissions.md` § The subject's call
#[tokio::test]
async fn an_ask_carries_the_description_claude_gave_its_command() {
    let (hydra, hub) = connected().await;
    open(&hub).await;
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "tool_call", "toolCallId": CALL, "title": "Terminal",
            "kind": "execute", "rawInput": {}, "_meta": {"claudeCode": {"toolName": "Bash"}}}),
    );
    hydra.record(
        SESSION,
        json!({"sessionUpdate": "tool_call_update", "toolCallId": CALL, "title": "ls",
            "rawInput": {"command": "ls", "description": "List the files"}}),
    );

    let asked = asked(&hydra, &hub).await;

    let subject = serde_json::to_value(&asked.subject).expect("encodes");
    assert_eq!(
        subject["toolCall"]["_meta"]["sh.uniji/toolCall"]["description"],
        "List the files"
    );
}
