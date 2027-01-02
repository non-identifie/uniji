//! `session/fork`: which chats offer it, the reply Orca is asked to copy through, and the fork's
//! first prompt.

use std::sync::Arc;

use serde_json::{Value, json};
use uniji_orca::Hub;
use uniji_orca::testing::{FakeOrca, recording};
use uniji_protocol::envelope::RpcError;
use uniji_protocol::event::Event;
use uniji_protocol::file::UploadFileRequest;
use uniji_protocol::prompt::ContentBlock;
use uniji_protocol::session::{
    ForkCapability, ForkHistory, ForkSessionRequest, OpenSessionRequest, OpenSessionResponse,
    SessionOrigin,
};
use uniji_server::backend::Backend as _;
use uniji_server::snapshot::SnapshotHold;

use crate::common::{
    connected, eventually, message, opened, pairs, read, rows, session_id, turn, until,
};

/// `text` said by the agent within the turn `turn`.
fn reply(id: &str, turn: &str, text: &str) -> Value {
    let mut item = message(id, "assistant", text);
    item["turnScope"] = json!({"kind": "turn", "turnItemId": turn});
    item
}

/// A message a person steered into the turn `turn`.
fn steered(id: &str, turn: &str, text: &str) -> Value {
    let mut item = reply(id, turn, text);
    item["body"]["role"] = "user".into();
    item
}

fn two_turns() -> Vec<Value> {
    vec![
        message("u1", "user", "First"),
        turn("t1", "completed"),
        reply("a1", "t1", "One"),
        message("u2", "user", "Second"),
        turn("t2", "completed"),
        reply("a2", "t2", "Two"),
    ]
}

/// A connected hub whose one chat, on Claude, holds `journal`, Claude registered with
/// `capabilities`.
async fn chat_on(capabilities: Value, journal: Vec<Value>) -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    fake.agent_capabilities("claude", capabilities);
    fake.journal(&session_id(), journal);
    let hub = connected(&fake).await;
    hub.adapters().await;
    (fake, hub)
}

fn checkpoint() -> Value {
    json!({"rewind": true, "fork": "checkpoint"})
}

/// A fork as the shared dispatch runs one: admitted by the grant, then sent.
async fn fork(hub: &Hub, params: ForkSessionRequest) -> Result<Value, RpcError> {
    let grant = hub.fork_capability(&params.session_id).await?;
    uniji_server::fork::admit(&params, grant.as_ref())?;
    hub.fork(params).await
}

fn whole() -> ForkSessionRequest {
    ForkSessionRequest::new(session_id())
}

fn go() -> Vec<ContentBlock> {
    vec![ContentBlock::from("Go on")]
}

async fn transcript(hub: &Hub, id: &str) -> Vec<(String, String)> {
    let request = OpenSessionRequest {
        session_id: id.to_string(),
        limit: None,
    };
    let reply = hub
        .open_session(request, &SnapshotHold::none())
        .await
        .expect("opens");
    read(&serde_json::from_value::<OpenSessionResponse>(reply).expect("an open session"))
}

async fn granted(hub: &Hub) -> Option<ForkCapability> {
    let row = rows(hub)
        .await
        .into_iter()
        .find(|row| row.id == session_id());
    row.expect("listed").uniji.capabilities.fork
}

fn created(fake: &FakeOrca) -> Value {
    fake.requests("agentSession.create")
        .pop()
        .expect("a create")
}

#[tokio::test]
async fn a_whole_session_forks_through_its_last_reply() {
    let (fake, hub) = chat_on(checkpoint(), two_turns()).await;
    assert_eq!(
        granted(&hub).await,
        Some(ForkCapability::carrying(vec![
            ForkHistory::Verbatim,
            ForkHistory::Context
        ]))
    );

    let forked = fork(&hub, whole()).await.expect("forks");

    assert_eq!(
        forked["_meta"]["sh.uniji/sessionFork"]["history"],
        "verbatim"
    );
    let create = created(&fake);
    assert_eq!(
        create["forkFrom"],
        json!({"sessionId": session_id(), "throughItemId": "a2"})
    );
    let workspace = &recording()["sessionFrames"][2]["sessions"][0]["workspaceId"];
    assert_eq!(
        create["worktree"],
        format!("id:{}", workspace.as_str().unwrap())
    );
    assert_eq!(create["agent"], "claude");
    let id = forked["sessionId"].as_str().expect("an id").to_string();
    assert_ne!(id, session_id());
    let source = read(&opened(&hub).await);
    assert_eq!(transcript(&hub, &id).await, source);
    assert_eq!(fake.requests("agentSession.send"), Vec::<Value>::new());
    let listed = eventually(
        async || rows(&hub).await,
        |listed| listed.iter().any(|row| row.id == id),
    )
    .await;
    let titles: Vec<&str> = listed.iter().map(|row| row.title.as_str()).collect();
    assert_eq!(titles.len(), 2);
    assert_eq!(titles[0], titles[1], "Orca keeps the source's name");
    let forked = listed.iter().find(|row| row.id == id).expect("listed");
    assert_eq!(forked.uniji.parent, Some(session_id()));
    assert_eq!(
        forked.uniji.origin,
        Some(Box::new(SessionOrigin::forked_through(session_id(), "a2")))
    );
}

#[tokio::test]
async fn a_forks_point_is_the_last_message_before_orcas_row() {
    let (fake, hub) = chat_on(checkpoint(), two_turns()).await;
    fake.echo_sends();

    let forked = fork(&hub, whole().with_message_id("u2").with_prompt(go()))
        .await
        .expect("forks");

    let id = forked["sessionId"].as_str().expect("an id");
    assert!(
        transcript(&hub, id)
            .await
            .contains(&("user_message".to_string(), "Go on".to_string()))
    );
    let listed = rows(&hub).await;
    let origin = |id: &str| {
        let row = listed.iter().find(|row| row.id == id).expect("listed");
        row.uniji.origin.as_deref().cloned()
    };
    assert_eq!(
        origin(id),
        Some(SessionOrigin::forked_through(session_id(), "a1"))
    );
    assert_eq!(origin(&session_id()), None, "the source says nothing");
}

#[tokio::test]
async fn a_fork_found_in_the_list_says_its_point_once_opened() {
    let mut fork = row("fork", "claude", Some("s2"));
    fork["forkedFrom"] = json!({"sessionId": "original"});
    let mut journal = inherited("claude:s1:a1");
    journal.extend([
        message("u2", "user", "Mine"),
        turn("t2", "completed"),
        reply("a2", "t2", "Two"),
    ]);
    let (_fake, hub) = host_of(vec![
        (fork, journal),
        (
            row("original", "claude", Some("s1")),
            answered("claude:s1:a1"),
        ),
    ])
    .await;
    let origin = async || {
        let listed = rows(&hub).await;
        let row = listed.into_iter().find(|row| row.id == "fork");
        row.expect("listed").uniji.origin.map(|origin| *origin)
    };
    assert_eq!(origin().await, Some(SessionOrigin::forked("original")));

    transcript(&hub, "fork").await;

    assert_eq!(
        origin().await,
        Some(SessionOrigin::forked_through("original", "claude:s1:a1"))
    );
}

#[tokio::test]
async fn a_marker_that_names_no_chat_still_gives_the_point() {
    let mut fork = row("fork", "claude", Some("s2"));
    fork["forkedFrom"] = json!({"sessionId": "original"});
    let mut journal = answered("a1");
    journal.push(
        json!({"itemId": "orca:forked-from", "body": {"kind": "status",
        "presentation": "forked-from", "text": "Forked from it"}}),
    );
    let (_fake, hub) = host_of(vec![(fork, journal)]).await;

    transcript(&hub, "fork").await;

    let listed = rows(&hub).await;
    assert_eq!(
        listed[0].uniji.origin.as_deref(),
        Some(&SessionOrigin::forked_through("original", "a1"))
    );
}

#[tokio::test]
async fn a_fork_before_a_prompt_goes_through_the_reply_before_it() {
    let (fake, hub) = chat_on(checkpoint(), two_turns()).await;

    let forked = fork(&hub, whole().with_message_id("u2"))
        .await
        .expect("forks");

    assert_eq!(created(&fake)["forkFrom"]["throughItemId"], "a1");
    assert_eq!(
        transcript(&hub, forked["sessionId"].as_str().unwrap()).await,
        pairs(&[
            ("user_message", "First"),
            ("agent_message", "One"),
            ("_sh.uniji/turn_end", "end_turn"),
        ])
    );
}

#[tokio::test]
async fn a_portable_fork_is_context_and_needs_its_prompt() {
    for capabilities in [
        json!({"rewind": true, "fork": "portable"}),
        json!({"rewind": true, "fork": "tip", "portableFork": true}),
    ] {
        let (fake, hub) = chat_on(capabilities, two_turns()).await;
        assert_eq!(
            granted(&hub).await,
            Some(ForkCapability::carrying(vec![ForkHistory::Context]))
        );
        let refused = fork(&hub, whole()).await.expect_err("no prompt");
        assert!(refused.is_fork_unsupported(), "{refused:?}");
        assert_eq!(fake.requests("agentSession.create"), Vec::<Value>::new());

        fake.echo_sends();
        let forked = fork(&hub, whole().with_prompt(go())).await.expect("forks");

        assert_eq!(
            forked["_meta"]["sh.uniji/sessionFork"]["history"],
            "context"
        );
        let sent = fake.requests("agentSession.send");
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0]["envelope"]["sessionId"], forked["sessionId"]);
        assert_eq!(sent[0]["body"]["blocks"][0]["text"], "Go on");
    }
}

#[tokio::test]
async fn an_agent_that_cannot_fork_offers_none() {
    for capabilities in [json!({"rewind": true}), json!({"fork": "tip"}), json!({})] {
        let (fake, hub) = chat_on(capabilities, two_turns()).await;

        assert_eq!(granted(&hub).await, None);
        let refused = fork(&hub, whole().with_prompt(go()))
            .await
            .expect_err("refused");

        assert!(refused.is_fork_unsupported(), "{refused:?}");
        assert_eq!(fake.requests("agentSession.create"), Vec::<Value>::new());
    }
}

#[tokio::test]
async fn a_host_older_than_the_fork_offers_none() {
    let fake = FakeOrca::start().await;
    let mut status = recording()["status"].clone();
    status["capabilities"]
        .as_array_mut()
        .expect("capabilities")
        .retain(|capability| capability != "agentSession.create.fork.v1");
    fake.replace_status(status);
    fake.agent_capabilities("claude", checkpoint());
    fake.journal(&session_id(), two_turns());
    let hub = connected(&fake).await;
    hub.adapters().await;

    assert_eq!(granted(&hub).await, None);
}

#[tokio::test]
async fn a_grant_is_read_before_any_client_asked_for_the_agents() {
    let fake = FakeOrca::start().await;
    fake.agent_capabilities("claude", checkpoint());
    fake.journal(&session_id(), two_turns());
    let hub = connected(&fake).await;

    assert!(hub.fork_capability(&session_id()).await.unwrap().is_some());
}

#[tokio::test]
async fn a_running_turn_is_left_out_of_a_whole_fork() {
    let mut journal = two_turns();
    journal[4] = turn("t2", "running");
    let (fake, hub) = chat_on(checkpoint(), journal).await;

    fork(&hub, whole()).await.expect("forks");

    assert_eq!(created(&fake)["forkFrom"]["throughItemId"], "a1");
}

#[tokio::test]
async fn a_prompt_orca_cannot_cut_before_is_no_fork_point() {
    let clear = json!({"itemId": "clear", "body": {"kind": "status", "text": "Context cleared",
        "contextClear": {"operationId": "c1", "afterFence": 1, "clearedAt": 15}}});
    let after_clear = {
        let mut journal = two_turns();
        journal.insert(3, clear);
        journal
    };
    let steered_in = vec![
        message("u1", "user", "First"),
        turn("t1", "completed"),
        reply("a1", "t1", "One"),
        steered("u2", "t1", "And this"),
        reply("a2", "t1", "Two"),
    ];
    let unanswered_between = vec![
        message("u1", "user", "First"),
        turn("t1", "completed"),
        reply("a1", "t1", "One"),
        message("ux", "user", "Stopped at once"),
        turn("tx", "interrupted"),
        message("u2", "user", "Second"),
    ];
    let cases = [
        ("the first prompt", "u1", two_turns()),
        ("no prompt", "a1", two_turns()),
        ("an unknown message", "u9", two_turns()),
        ("behind a context clear", "u2", after_clear),
        ("a steered message", "u2", steered_in),
        ("past an unanswered prompt", "u2", unanswered_between),
    ];
    for (case, at, journal) in cases {
        let (fake, hub) = chat_on(checkpoint(), journal).await;

        let refused = fork(&hub, whole().with_message_id(at))
            .await
            .expect_err(case);

        assert_eq!(refused.reason(), Some("noForkPoint"), "{case}: {refused:?}");
        assert_eq!(
            fake.requests("agentSession.create"),
            Vec::<Value>::new(),
            "{case}"
        );
    }
}

#[tokio::test]
async fn a_prompt_after_a_steered_turn_forks_through_that_turn() {
    let journal = vec![
        message("u1", "user", "First"),
        turn("t1", "completed"),
        reply("a1", "t1", "One"),
        steered("s1", "t1", "And this"),
        reply("a2", "t1", "Two"),
        steered("s2", "t1", "Stop there"),
        message("u2", "user", "Second"),
    ];
    let (fake, hub) = chat_on(checkpoint(), journal).await;

    fork(&hub, whole().with_message_id("u2"))
        .await
        .expect("forks");

    assert_eq!(created(&fake)["forkFrom"]["throughItemId"], "a2");
}

#[tokio::test]
async fn a_chat_with_no_finished_reply_has_nothing_to_fork() {
    let (_fake, hub) = chat_on(checkpoint(), vec![message("u1", "user", "First")]).await;

    let refused = fork(&hub, whole()).await.expect_err("nothing to copy");

    assert_eq!(refused.reason(), Some("noForkPoint"), "{refused:?}");
}

#[tokio::test]
async fn a_fork_runs_where_its_source_does() {
    let fake = FakeOrca::start().await;
    let workspace = recording()["sessionFrames"][2]["sessions"][0]["workspaceId"].clone();
    fake.workspaces(vec![json!({"worktreeId": workspace, "path": "/w"})]);
    fake.agent_capabilities("claude", checkpoint());
    fake.journal(&session_id(), two_turns());
    let hub = connected(&fake).await;
    let at = |cwd: &str| ForkSessionRequest {
        cwd: Some(cwd.to_string()),
        ..whole()
    };

    let refused = fork(&hub, at("/elsewhere")).await.expect_err("refused");
    assert_eq!(fake.requests("agentSession.create"), Vec::<Value>::new());
    let runs_in = rows(&hub).await[0].cwd.clone().expect("a cwd");
    fork(&hub, at(runs_in.to_str().unwrap()))
        .await
        .expect("the source's own directory");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn a_refused_first_prompt_leaves_no_fork() {
    let (fake, hub) = chat_on(checkpoint(), two_turns()).await;
    fake.refuse_sends("no account is signed in");
    let mut events = hub.greet().await;

    let refused = fork(&hub, whole().with_prompt(go()))
        .await
        .expect_err("refused");

    assert!(
        refused.message.contains("no account is signed in"),
        "{refused:?}"
    );
    let id = created(&fake)["envelope"]["sessionId"].clone();
    assert_eq!(fake.requests("agentSession.delete")[0]["sessionId"], id);
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(rows(&hub).await.len(), 1);
    while let Some(heard) = futures::FutureExt::now_or_never(events.recv()) {
        let event = heard.expect("an event").emitted.0;
        assert!(
            !matches!(&event, Event::SessionChanged(changed) if id == changed.session.id.as_str()),
            "{event:?}"
        );
        assert!(!matches!(event, Event::SessionDeleted(_)), "{event:?}");
    }
}

#[tokio::test]
async fn a_refused_fork_orca_keeps_is_listed_and_named() {
    let (fake, hub) = chat_on(checkpoint(), two_turns()).await;
    fake.refuse_sends("no account is signed in");
    fake.refuse_deletes("unavailable");

    let refused = fork(&hub, whole().with_prompt(go()))
        .await
        .expect_err("refused");

    let id = created(&fake)["envelope"]["sessionId"].clone();
    assert!(
        refused.message.contains(id.as_str().unwrap()),
        "{refused:?}"
    );
    eventually(async || rows(&hub).await, |rows| rows.len() == 2).await;
    assert!(rows(&hub).await.iter().any(|row| id == row.id.as_str()));
}

#[tokio::test]
async fn a_prompt_orca_scopes_to_the_turn_it_opened_is_a_fork_point() {
    let mut journal = two_turns();
    journal[3] = steered("u2", "t2", "Second");
    journal[4]["body"]["userItemId"] = json!("u2");
    let (fake, hub) = chat_on(checkpoint(), journal).await;

    fork(&hub, whole().with_message_id("u2"))
        .await
        .expect("forks");

    assert_eq!(created(&fake)["forkFrom"]["throughItemId"], "a1");
}

#[tokio::test]
async fn a_forks_prompt_carries_what_was_uploaded_for_its_source() {
    let (fake, hub) = chat_on(checkpoint(), two_turns()).await;
    fake.echo_sends();
    let link = hub
        .upload(UploadFileRequest {
            session_id: session_id(),
            name: "notes.txt".into(),
            mime_type: "text/plain".into(),
            data: "aGk=".into(),
        })
        .await
        .expect("uploaded");
    let prompt = vec![serde_json::from_value(link).expect("a block")];

    let forked = fork(&hub, whole().with_prompt(prompt.clone()))
        .await
        .expect("forks");

    let stored = &fake.requests("agentSessionAttachment.uploadStart")[0];
    assert_eq!(stored["sessionId"], forked["sessionId"]);
    let gone = fork(&hub, whole().with_prompt(prompt))
        .await
        .expect_err("spent");
    assert_eq!(gone.reason(), Some("uploadGone"), "{gone:?}");
    assert_eq!(fake.requests("agentSession.create").len(), 1);
}

#[tokio::test]
async fn a_bots_home_chat_forks_into_an_ordinary_chat() {
    let fake = FakeOrca::start().await;
    fake.agent_capabilities("claude", checkpoint());
    fake.bots(json!({"botsEnabled": true, "bots": [
        {"id": "b1", "name": "Scout", "avatar": "", "chatSessionId": session_id()}]}));
    fake.journal(&session_id(), two_turns());
    let hub = connected(&fake).await;
    until(|| fake.watchers() > 0).await;

    let forked = fork(&hub, whole()).await.expect("forks");

    eventually(async || rows(&hub).await, |rows| rows.len() == 2).await;
    let bots: Vec<bool> = rows(&hub)
        .await
        .into_iter()
        .filter(|row| forked["sessionId"] == row.id.as_str())
        .map(|row| row.extensions.contains_key("sh.uniji/bot"))
        .collect();
    assert_eq!(bots, [false]);
}

/// The recorded chat's row as `session_id`, run by `agent`, whose saved conversation is `head`.
fn row(session_id: &str, agent: &str, head: Option<&str>) -> Value {
    let mut row = recording()["sessionFrames"][2]["sessions"][0].clone();
    row["sessionId"] = session_id.into();
    row["agent"] = agent.into();
    match head {
        Some(id) => row["providerSession"] = json!({"key": "session_id", "id": id}),
        None => {
            row.as_object_mut()
                .expect("a row")
                .remove("providerSession");
        }
    }
    row
}

fn forked_from(source: &str) -> Value {
    json!({"itemId": "orca:forked-from", "body": {"kind": "status", "presentation": "forked-from",
        "text": "Forked from the source", "forkedFrom": {"sessionId": source}}})
}

/// One finished turn, answered by the item `reply_id`.
fn answered(reply_id: &str) -> Vec<Value> {
    vec![
        message("u1", "user", "First"),
        turn("t1", "completed"),
        reply(reply_id, "t1", "One"),
    ]
}

/// A connected hub on a host holding `chats`, each a row and its journal, Claude and Codex both
/// forking at a checkpoint.
async fn host_of(chats: Vec<(Value, Vec<Value>)>) -> (FakeOrca, Arc<Hub>) {
    let fake = FakeOrca::start().await;
    for agent in ["claude", "codex"] {
        fake.agent_capabilities(agent, checkpoint());
    }
    let mut listed = Vec::new();
    for (row, journal) in chats {
        fake.journal(row["sessionId"].as_str().expect("an id"), journal);
        listed.push(row);
    }
    fake.list_rows(Value::Array(listed));
    fake.echo_sends();
    let hub = connected(&fake).await;
    hub.adapters().await;
    (fake, hub)
}

fn inherited(reply_id: &str) -> Vec<Value> {
    let mut journal = answered(reply_id);
    journal.push(forked_from("original"));
    journal
}

#[tokio::test]
async fn a_reply_orca_can_only_copy_forks_as_context() {
    let id = session_id();
    let cases = [
        (
            "no saved conversation",
            vec![(row(&id, "claude", None), answered("claude:s1:a1"))],
        ),
        (
            "another agent's reply",
            vec![(row(&id, "claude", Some("s1")), answered("codex:th1:tn1:0"))],
        ),
        (
            "another agent's imported reply",
            vec![(
                row(&id, "claude", Some("s1")),
                answered("legacy:codex:th1:r1"),
            )],
        ),
        (
            "an earlier Codex thread's reply",
            vec![(row(&id, "codex", Some("th2")), answered("codex:th1:tn1:0"))],
        ),
        (
            "inherited from a chat with no saved conversation",
            vec![
                (row(&id, "claude", Some("s2")), inherited("claude:s1:a1")),
                (row("original", "claude", None), answered("claude:s1:a1")),
            ],
        ),
        (
            "inherited from an earlier thread of the original",
            vec![
                (row(&id, "codex", Some("th3")), inherited("codex:th1:tn1:0")),
                (
                    row("original", "codex", Some("th2")),
                    answered("codex:th1:tn1:0"),
                ),
            ],
        ),
    ];
    for (case, chats) in cases {
        let (fake, hub) = host_of(chats).await;

        let refused = fork(&hub, whole()).await.expect_err(case);
        assert!(refused.is_fork_unsupported(), "{case}: {refused:?}");
        assert_eq!(
            fake.requests("agentSession.create"),
            Vec::<Value>::new(),
            "{case}"
        );

        let forked = fork(&hub, whole().with_prompt(go())).await.expect(case);
        assert_eq!(
            forked["_meta"]["sh.uniji/sessionFork"]["history"], "context",
            "{case}"
        );
    }
}

#[tokio::test]
async fn a_reply_the_agents_own_copy_reaches_forks_verbatim() {
    let id = session_id();
    let cases = [
        (
            "Claude's, from an earlier session of its own",
            vec![(row(&id, "claude", Some("s2")), answered("claude:s1:a1"))],
        ),
        (
            "the Codex thread's",
            vec![(row(&id, "codex", Some("th1")), answered("codex:th1:tn1:0"))],
        ),
        (
            "inherited under the fork's own thread",
            vec![
                (row(&id, "codex", Some("th2")), inherited("codex:th2:tn1:0")),
                (
                    row("original", "codex", Some("th1")),
                    answered("codex:th1:tn1:0"),
                ),
            ],
        ),
        (
            "inherited by a portable fork, whose original still reaches it",
            vec![
                (row(&id, "codex", Some("th2")), inherited("codex:th1:tn1:0")),
                (
                    row("original", "codex", Some("th1")),
                    answered("codex:th1:tn1:0"),
                ),
            ],
        ),
        (
            "inherited under a thread id Orca encodes",
            vec![
                (
                    row(&id, "codex", Some("th:2")),
                    inherited("codex:th%3A2:tn1:0"),
                ),
                (
                    row("original", "codex", Some("th:1")),
                    answered("codex:th%3A1:tn1:0"),
                ),
            ],
        ),
    ];
    for (case, chats) in cases {
        let (_fake, hub) = host_of(chats).await;

        let forked = fork(&hub, whole()).await.expect(case);

        assert_eq!(
            forked["_meta"]["sh.uniji/sessionFork"]["history"], "verbatim",
            "{case}"
        );
    }
}

#[tokio::test]
async fn an_inherited_reply_whose_original_is_gone_is_refused_by_orca() {
    let chat = (
        row(&session_id(), "claude", Some("s2")),
        inherited("claude:s1:a1"),
    );
    let (fake, hub) = host_of(vec![chat]).await;

    let refused = fork(&hub, whole()).await.expect_err("no original");

    assert_eq!(fake.requests("agentSession.create").len(), 1);
    assert!(
        refused.message.contains("no longer on this computer"),
        "{refused:?}"
    );
}

/// `count` messages a person sent and no agent answered.
fn unanswered(count: usize) -> Vec<Value> {
    (0..count)
        .map(|at| message(&format!("x{at}"), "user", "More"))
        .collect()
}

/// How many pages of the original were read, and how a promptless fork of a chat that inherited
/// its reply went, its original holding `journal` and running a later Codex thread.
async fn fork_of_a_long_original(journal: Vec<Value>) -> (usize, Result<Value, RpcError>) {
    let chats = vec![
        (
            row(&session_id(), "codex", Some("th3")),
            inherited("codex:th1:tn1:0"),
        ),
        (row("original", "codex", Some("th2")), journal),
    ];
    let (fake, hub) = host_of(chats).await;
    let forked = fork(&hub, whole()).await;
    let pages = fake.requests("agentSession.history");
    let pages = pages.iter().filter(|page| page["sessionId"] == "original");
    (pages.count(), forked)
}

#[tokio::test]
async fn an_original_is_read_back_no_further_than_the_reply() {
    let mut journal = unanswered(300);
    journal.extend(answered("codex:th1:tn1:0"));

    let (pages, forked) = fork_of_a_long_original(journal).await;

    assert!(forked.expect_err("context").is_fork_unsupported());
    assert_eq!(pages, 1);
}

#[tokio::test]
async fn a_reply_too_far_back_in_its_original_is_left_to_orca() {
    let mut journal = answered("codex:th1:tn1:0");
    journal.extend(unanswered(5_300));

    let (pages, forked) = fork_of_a_long_original(journal).await;

    let forked = forked.expect("forks");
    assert_eq!(
        forked["_meta"]["sh.uniji/sessionFork"]["history"],
        "verbatim"
    );
    assert_eq!(pages, 26);
}
