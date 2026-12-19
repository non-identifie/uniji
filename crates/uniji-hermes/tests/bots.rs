//! A bot's canonical chat as a row.

use crate::common;
use uniji_server::snapshot::SnapshotHold;

use insta::assert_json_snapshot;
use serde_json::{Value, json};
use uniji_hermes::Hub;
use uniji_hermes::testing::FakeHermes;
use uniji_protocol::file::FetchFileRequest;
use uniji_protocol::prompt::PromptRequestExt;
use uniji_protocol::session::{
    ArchiveSessionRequest, DeleteSessionRequest, ListSessionsRequest, ListSessionsResponse,
    OpenSessionRequest, ResumeSessionRequest, SessionInfo, SessionMark, SetMarkRequest,
    SetSessionTitleRequest, UnarchiveSessionRequest,
};
use uniji_protocol::session_options::SessionConfigOptionCategory;

use common::connected;

const BOT: &str = "20261107_bot";
const OPS: &str = "20261107_ops";

fn profile(name: &str, title: Option<&str>, canonical: Option<&str>) -> Value {
    json!({
        "name": name,
        "is_default": name == "default",
        "display_name": "",
        "has_avatar": title.is_some(),
        "ui_meta": title.map(|title| json!({"hermes-bots": {"title": title}})),
        "canonical_session": canonical.map(|id| json!({
            "id": id,
            "resolved_id": id,
            "preview": "Everything checks out.",
            "started_at": 1_794_000_000.0,
            "last_active": 1_794_000_100.0,
            "message_count": 4,
        })),
    })
}

fn row(id: &str) -> Value {
    json!({
        "id": id,
        "source": "desktop",
        "runtime_revision": 1,
        "runtime_generation": 0,
        "pinned": 0,
        "last_read_at": null,
        "last_activity_at": 1_794_000_100.0,
    })
}

fn with_roster(fake: &FakeHermes, profiles: &[Value]) {
    fake.answer_next("profiles.list", Ok(json!({"profiles": profiles})));
    fake.session_row(row(BOT));
    fake.session_row(row(OPS));
}

async fn listed(hub: &Hub) -> Vec<SessionInfo> {
    let reply = hub
        .list_sessions(ListSessionsRequest::default())
        .await
        .expect("lists");
    let result: ListSessionsResponse = serde_json::from_value(reply).expect("a list result");
    result.sessions
}

fn bots(rows: &[SessionInfo]) -> Vec<&SessionInfo> {
    rows.iter()
        .filter(|row| uniji_hermes::bot::of(row).is_some())
        .collect()
}

fn lists(fake: &FakeHermes) -> usize {
    fake.requests()
        .iter()
        .filter(|request| request["method"] == "session.list")
        .count()
}

async fn juno() -> (FakeHermes, std::sync::Arc<Hub>) {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);
    listed(&hub).await;
    (fake, hub)
}

#[tokio::test]
async fn only_canonical_chats_list() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);
    fake.answer_next(
        "session.list",
        Ok(json!({"sessions": [
            {"id": "hidden-1", "title": "Group: room", "hidden": true, "message_count": 2},
        ]})),
    );

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows).len(), 1);
    assert_eq!(bots(&rows)[0].id, BOT);
    assert!(
        rows.iter()
            .filter(|row| row.id == "hidden-1")
            .all(|row| uniji_hermes::bot::of(row).is_none())
    );
}

#[tokio::test]
async fn a_missing_canonical_chat_lists_no_row() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), None)]);

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows).len(), 0);
}

#[tokio::test]
async fn the_name_follows_desktops_order() {
    let (fake, hub) = connected().await;
    let mut named = profile("work-bot", None, Some(OPS));
    named["display_name"] = json!("Display");
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT)), named]);

    let rows = listed(&hub).await;

    let titles: Vec<&str> = bots(&rows).iter().map(|row| row.title.as_str()).collect();
    assert!(titles.contains(&"Juno"), "{titles:?}");
    assert!(titles.contains(&"Display"), "{titles:?}");
}

#[tokio::test]
async fn an_unnamed_default_reads_hermes() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", None, Some(BOT))]);

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows)[0].title, "Hermes");
}

#[tokio::test]
async fn an_unnamed_profile_reads_its_name_in_words() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("work-bot", None, Some(OPS))]);

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows)[0].title, "Work Bot");
}

fn model_of(row: &SessionInfo) -> Vec<String> {
    row.uniji
        .settings
        .iter()
        .flatten()
        .filter(|setting| setting.category == Some(SessionConfigOptionCategory::Model))
        .map(|setting| format!("{:?}", setting.value))
        .collect()
}

#[tokio::test]
async fn a_bot_row_carries_its_profiles_default_model() {
    let (fake, hub) = connected().await;
    let mut juno = profile("default", Some("Juno"), Some(BOT));
    juno["model"] = json!("claude-opus-5-5");
    with_roster(&fake, &[juno]);

    let rows = listed(&hub).await;

    let model = model_of(bots(&rows)[0]);
    assert_eq!(model.len(), 1, "{model:?}");
    assert!(model[0].contains("Opus"), "{model:?}");
}

async fn juno_on_opus_with_a_chat_on_sol() -> (FakeHermes, std::sync::Arc<Hub>, SessionInfo) {
    let (fake, hub) = connected().await;
    let mut juno = profile("default", Some("Juno"), Some(BOT));
    juno["model"] = json!("claude-opus-5-5");
    with_roster(&fake, &[juno]);
    let mut stored = row(BOT);
    stored["model"] = json!("gpt-6.2-sol");
    fake.session_row(stored);
    let bot = bots(&listed(&hub).await)[0].clone();
    (fake, hub, bot)
}

#[tokio::test]
async fn a_bot_row_reads_the_chats_stored_model_over_the_profiles() {
    let (_fake, _hub, bot) = juno_on_opus_with_a_chat_on_sol().await;

    assert_eq!(model_of(&bot), [r#"Label("GPT-6.2 Sol")"#]);
}

#[tokio::test]
async fn a_held_bot_row_follows_its_chats_live_model_and_keeps_it_once_released() {
    let (fake, hub, _) = juno_on_opus_with_a_chat_on_sol().await;
    hub.set_bot_idle(IDLE);
    let mut events = hub.events();
    let mut held = leased(&json!([]));
    held["info"] = json!({"model": "gpt-6.2-sol", "provider": "openai-codex"});
    fake.answer_next("session.resume", Ok(held));
    fake.answer_next("session.detach", Ok(handed_back()));
    opened_bot(&hub).await;

    fake.push(json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": "session.info", "session_id": "rt-1",
        "payload": {"model": "claude-sonnet-5", "provider": "anthropic"}
    }}));

    let mut changed = Vec::new();
    while changed.len() < 2 {
        changed.push(
            common::until(&mut events, |event| match event {
                uniji_protocol::event::Event::SessionChanged(params)
                    if params.session.id == BOT =>
                {
                    Some(params.session.clone())
                }
                _ => None,
            })
            .await,
        );
    }
    let sonnet = [r#"Label("Sonnet 5")"#];
    assert_eq!(model_of(&changed[0]), sonnet);
    assert_eq!(
        changed[1].status().clone(),
        uniji_protocol::session::SessionState::Asleep
    );
    assert_eq!(model_of(&changed[1]), sonnet);
}

#[tokio::test]
async fn a_bot_row_reads_the_described_model_when_the_roster_names_none() {
    let (fake, hub) = connected().await;
    let mut ops = profile("ops", Some("Ops"), Some(OPS));
    ops["model"] = json!("");
    with_roster(&fake, &[ops]);
    fake.answer_next(
        "profiles.describe",
        Ok(json!({"name": "ops", "model": {"provider": "openai-codex", "default": "gpt-6.2-sol"}})),
    );

    let rows = listed(&hub).await;

    assert_eq!(model_of(bots(&rows)[0]), [r#"Label("GPT-6.2 Sol")"#]);
    let described = fake
        .requests()
        .into_iter()
        .find(|request| request["method"] == "profiles.describe")
        .expect("described");
    assert_eq!(described["params"]["name"], "ops");
}

#[tokio::test]
async fn a_failed_describe_keeps_the_model_last_read_and_an_empty_one_clears_it() {
    let (fake, hub) = connected().await;
    let mut ops = profile("ops", Some("Ops"), Some(OPS));
    ops["model"] = json!("");
    let roster = json!({"profiles": [ops]});
    with_roster(&fake, &[ops.clone()]);
    fake.answer_next(
        "profiles.describe",
        Ok(json!({"model": {"provider": "openai-codex", "default": "gpt-6.2-sol"}})),
    );
    listed(&hub).await;

    fake.answer_next("profiles.list", Ok(roster.clone()));
    fake.answer_next("profiles.describe", Err((-32000, "state.db is locked")));
    let kept = listed(&hub).await;
    assert_eq!(model_of(bots(&kept)[0]), [r#"Label("GPT-6.2 Sol")"#]);

    fake.answer_next("profiles.list", Ok(roster));
    fake.answer_next(
        "profiles.describe",
        Ok(json!({"model": {"provider": "", "default": ""}})),
    );
    let cleared = listed(&hub).await;
    assert_eq!(model_of(bots(&cleared)[0]), Vec::<String>::new());
}

#[tokio::test]
async fn a_profile_without_a_model_gives_its_bot_row_none() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);

    let rows = listed(&hub).await;

    assert_eq!(model_of(bots(&rows)[0]), Vec::<String>::new());
}

#[tokio::test]
async fn a_bot_without_an_avatar_has_none() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", None, Some(BOT))]);

    let rows = listed(&hub).await;

    assert_eq!(
        uniji_hermes::bot::of(bots(&rows)[0]).and_then(|bot| bot.avatar),
        None
    );
}

#[tokio::test]
async fn close_archive_delete_rename_refuse_on_a_bot() {
    let (fake, hub) = juno().await;
    let invalid = uniji_protocol::envelope::error_code::INVALID_PARAMS;

    let closed = hub
        .archive(ArchiveSessionRequest::new(BOT))
        .await
        .expect_err("close refused");
    let deleted = hub
        .delete(DeleteSessionRequest::new(BOT))
        .await
        .expect_err("delete refused");
    let renamed = hub
        .rename(SetSessionTitleRequest::new(BOT, "New"))
        .await
        .expect_err("rename refused");
    let restored = hub
        .unarchive(UnarchiveSessionRequest::new(BOT))
        .await
        .expect_err("unarchive refused");

    for refused in [closed, deleted, renamed, restored] {
        assert_eq!(refused.code, invalid);
        assert_eq!(refused.reason(), Some("sessionIsBot"));
    }
    for method in [
        "session.archive",
        "session.delete",
        "session.title",
        "session.close",
    ] {
        assert!(
            !fake
                .requests()
                .iter()
                .any(|request| request["method"] == method),
            "sent {method}"
        );
    }
}

#[tokio::test]
async fn a_close_before_any_list_still_refuses() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);

    let refused = hub
        .archive(ArchiveSessionRequest::new(BOT))
        .await
        .expect_err("close refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request["method"] == "session.archive")
    );
}

#[tokio::test]
async fn resume_carries_the_rows_source() {
    let (fake, hub) = juno().await;
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": "rt-1", "messages": []})),
    );

    let _ = hub
        .open_session(
            OpenSessionRequest {
                session_id: BOT.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await;

    let resume = fake
        .requests()
        .into_iter()
        .find(|request| request["method"] == "session.resume")
        .expect("a resume");
    assert_eq!(resume["params"]["source"], "desktop");
}

#[tokio::test]
async fn resuming_a_listed_bot_lists_nothing_again() {
    let (fake, hub) = juno().await;
    let lists_before = lists(&fake);
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": "rt-1", "messages": []})),
    );

    hub.resume(ResumeSessionRequest::of(BOT))
        .await
        .expect("resumes");

    assert_eq!(lists(&fake), lists_before);
}

#[tokio::test]
async fn resuming_a_row_archived_from_hermes_unarchives_it() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);
    fake.answer_next(
        "session.list",
        Ok(json!({"sessions": [{"id": "plain-1", "title": "Plain", "message_count": 2}]})),
    );
    listed(&hub).await;
    fake.answer_next("session.list", Ok(json!({"sessions": []})));
    fake.answer_next("session.archive", Ok(json!({})));
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": "rt-1", "messages": []})),
    );

    hub.resume(ResumeSessionRequest::of("plain-1"))
        .await
        .expect("resumes");

    assert!(fake.requests().iter().any(|request| {
        request["method"] == "session.archive" && request["params"]["archived"] == false
    }));
}

#[tokio::test]
async fn an_open_before_any_list_carries_the_source_and_profile() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("ops", Some("Ops Bot"), Some(OPS))]);
    fake.answer_next(
        "session.resume",
        Ok(json!({"session_id": "rt-1", "messages": []})),
    );

    let _ = hub
        .open_session(
            OpenSessionRequest {
                session_id: OPS.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await;

    let resume = fake
        .requests()
        .into_iter()
        .find(|request| request["method"] == "session.resume")
        .expect("a resume");
    assert_eq!(resume["params"]["source"], "desktop");
    assert_eq!(resume["params"]["profile"], "ops");
}

#[tokio::test]
async fn a_bot_serves_rewind_fork_steer_and_cancel() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);

    let rows = listed(&hub).await;

    let caps = &bots(&rows)[0].uniji.capabilities;
    assert!(caps.rewind.is_some());
    assert!(caps.fork.is_some());
    assert!(caps.steer.is_some());
    assert!(caps.cancel.is_some());
}

#[tokio::test]
async fn a_named_profile_carries_its_profile_on_writes() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("ops", Some("Ops Bot"), Some(OPS))]);
    listed(&hub).await;

    hub.set_mark(SetMarkRequest {
        session_id: OPS.into(),
        mark: SessionMark::Pinned,
    })
    .await
    .expect("pins");

    assert_eq!(fake.patches()[0]["profile"], "ops");
    assert!(
        fake.reads()
            .iter()
            .any(|read| read == &format!("/api/sessions/{OPS}?profile=ops")),
        "{:?}",
        fake.reads()
    );
}

#[tokio::test]
async fn the_default_profile_names_no_profile() {
    let (fake, hub) = juno().await;

    hub.set_mark(SetMarkRequest {
        session_id: BOT.into(),
        mark: SessionMark::Pinned,
    })
    .await
    .expect("pins");

    assert_eq!(fake.patches()[0].get("profile"), None);
}

#[tokio::test]
async fn the_avatar_fetches_by_uri() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);
    avatar_is(&fake, "iVBOR");
    let rows = listed(&hub).await;
    let uri = bot_avatar(&rows);
    assert!(uri.contains("?v="), "{uri} carries a version");
    avatar_is(&fake, "R0lGO");

    let fetched = hub
        .fetch(FetchFileRequest {
            agent: None,
            uri: uri.clone(),
            session_id: None,
            preview: None,
        })
        .await
        .expect("fetched");

    assert_eq!(fetched["blob"], "R0lGO");
    assert_eq!(fetched["mimeType"], "image/png");
    assert_eq!(fetched["uri"], uri);
}

fn avatar_is(fake: &FakeHermes, blob: &str) {
    fake.answer_next(
        "profiles.get_asset",
        Ok(json!({"found": true, "mime": "image/png", "data": format!("data:image/png;base64,{blob}")})),
    );
}

fn bot_avatar(rows: &[SessionInfo]) -> String {
    uniji_hermes::bot::of(bots(rows)[0])
        .and_then(|bot| bot.avatar)
        .expect("an avatar")
}

/// The agent's avatar, then the bot row's, each off its own roster read.
async fn avatars_read(fake: &FakeHermes, hub: &Hub, blob: &str) -> (String, String) {
    let roster = json!({"profiles": [profile("default", Some("Juno"), Some(BOT))]});
    fake.answer_next("profiles.list", Ok(roster.clone()));
    avatar_is(fake, blob);
    let agent = hub
        .agents()
        .await
        .into_iter()
        .find(|agent| agent.name == "hermes")
        .and_then(|agent| agent.icons.into_iter().next())
        .map(|icon| icon.src)
        .expect("an agent avatar");
    fake.answer_next("profiles.list", Ok(roster));
    avatar_is(fake, blob);
    (agent, bot_avatar(&listed(hub).await))
}

#[tokio::test]
async fn a_changed_avatar_is_a_new_uri_and_an_unchanged_one_keeps_its_uri() {
    let (fake, hub) = connected().await;
    fake.session_row(row(BOT));

    let (agent, bot) = avatars_read(&fake, &hub, "iVBOR").await;
    assert_eq!(agent, bot);
    let unchanged = avatars_read(&fake, &hub, "iVBOR").await;
    assert_eq!(unchanged, (agent.clone(), bot.clone()));
    let (changed_agent, changed_bot) = avatars_read(&fake, &hub, "R0lGO").await;
    assert_ne!(changed_agent, agent);
    assert_ne!(changed_bot, bot);
    assert_eq!(changed_agent, changed_bot);
}

#[tokio::test]
async fn another_uri_is_refused() {
    let (_fake, hub) = juno().await;

    let refused = hub
        .fetch(FetchFileRequest {
            agent: None,
            uri: "uniji://media/elsewhere".into(),
            session_id: None,
            preview: None,
        })
        .await
        .expect_err("refused");

    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
}

#[tokio::test]
async fn a_bot_gone_from_the_roster_leaves_the_list() {
    let (fake, hub) = juno().await;
    let mut events = hub.events();
    fake.answer_next(
        "profiles.list",
        Ok(json!({"profiles": [profile("default", Some("Juno"), None)]})),
    );

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    let gone = common::until(&mut events, |event| match event {
        uniji_protocol::event::Event::SessionDeleted(params) => Some(params.session_id.clone()),
        _ => None,
    })
    .await;
    assert_eq!(gone, BOT);
}

fn delivery_rows() -> Value {
    json!([
        {"role": "user", "text": "hello", "row_id": 1, "timestamp": 1_794_000_000.0},
        {"role": "assistant", "text": "hi", "row_id": 2, "timestamp": 1_794_000_001.0},
        {
            "role": "user",
            "display_kind": "internal_notification",
            "text": "[Cronjob \"Morning digest\" output \u{2014} scheduled job, not the user.]\n\nSources: 14",
            "row_id": 3,
            "timestamp": 1_794_000_100.0,
        },
    ])
}

fn resumed(rows: &Value) -> Value {
    json!({"session_id": "rt-1", "messages": rows, "running": false, "status": "idle"})
}

async fn opened_bot(hub: &Hub) -> uniji_protocol::session::OpenSessionResponse {
    let opened = hub
        .open_session(
            OpenSessionRequest {
                session_id: BOT.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");
    serde_json::from_value(opened).expect("an open result")
}

fn deliveries(
    opened: &uniji_protocol::session::OpenSessionResponse,
) -> Vec<uniji_protocol::entry::Delivery> {
    opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            uniji_protocol::entry::EntryBody::UserMessage(message) => {
                uniji_protocol::entry::delivery(message)
            }
            _ => None,
        })
        .collect()
}

#[derive(Debug, PartialEq)]
enum Told {
    Replaced,
    Joined,
}

/// How a re-read reached clients: a replacement, or the delivery's own entry.
async fn told(
    events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>,
) -> Told {
    common::until(events, |event| match event {
        uniji_protocol::event::Event::TranscriptReplaced(params) if params.session_id == BOT => {
            Some(Told::Replaced)
        }
        uniji_protocol::event::Event::TranscriptEntry(params)
            if params.session_id == BOT
                && matches!(
                    &params.entry.body,
                    uniji_protocol::entry::EntryBody::UserMessage(message)
                        if uniji_protocol::entry::delivery(message).is_some()
                ) =>
        {
            Some(Told::Joined)
        }
        _ => None,
    })
    .await
}

fn user_texts(opened: &uniji_protocol::session::OpenSessionResponse) -> Vec<String> {
    common::user_messages(&opened.transcript)
        .into_iter()
        .map(|entry| serde_json::to_string(&entry.body).expect("serializes"))
        .collect()
}

#[tokio::test]
async fn a_delivery_on_an_open_bot_joins_its_transcript() {
    let (fake, hub) = juno().await;
    let rows = delivery_rows();
    let read = rows.as_array().expect("rows")[..2].to_vec();
    fake.answer_next("session.resume", Ok(resumed(&json!(read))));
    opened_bot(&hub).await;
    let mut events = hub.events();
    with_roster(&fake, &[moved_roster(3)]);
    fake.answer_next("session.resume", Ok(resumed(&rows)));

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    assert_eq!(told(&mut events).await, Told::Joined);
    let read = opened_bot(&hub).await;
    assert_eq!(
        deliveries(&read),
        vec![uniji_protocol::entry::Delivery {
            name: "Morning digest".into()
        }]
    );
    assert_eq!(
        user_texts(&read).len(),
        2,
        "hello and the delivery, once each"
    );
}

#[tokio::test]
async fn a_row_continuing_the_last_turn_replaces_the_transcript() {
    let (fake, hub) = juno().await;
    let rows = delivery_rows();
    let rows = rows.as_array().expect("rows");
    fake.answer_next("session.resume", Ok(resumed(&json!(rows[..1]))));
    opened_bot(&hub).await;
    let mut events = hub.events();
    with_roster(&fake, &[moved_roster(2)]);
    fake.answer_next("session.resume", Ok(resumed(&json!(rows[..2]))));

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    common::until(&mut events, |event| match event {
        uniji_protocol::event::Event::TranscriptReplaced(params) if params.session_id == BOT => {
            Some(())
        }
        _ => None,
    })
    .await;
}

fn bot_event(kind: &str, payload: &Value, seq: u64) -> Value {
    json!({"jsonrpc": "2.0", "method": "event", "params": {
        "type": kind, "session_id": "rt-1", "payload": payload, "seq": 2000 + seq
    }})
}

#[tokio::test]
async fn a_turn_run_here_is_not_read_again() {
    let (fake, hub) = juno().await;
    fake.answer_next("session.resume", Ok(resumed(&json!([]))));
    opened_bot(&hub).await;
    let mut events = hub.events();
    fake.answer_next_behind(
        "prompt.submit",
        vec![
            bot_event("message.start", &json!({}), 1),
            bot_event(
                "message.complete",
                &json!({"status": "complete", "text": "hi"}),
                2,
            ),
        ],
        Ok(json!({"status": "streaming", "user_row_id": 1})),
    );
    hub.prompt(
        uniji_protocol::prompt::PromptRequest::text(BOT, "hello"),
        uniji_server::backend::Withdrawal::never(),
    )
    .await
    .expect("accepted");
    common::until_turn_end(&mut events).await;
    let rows = delivery_rows();
    with_roster(&fake, &[moved_roster(2)]);
    fake.answer_next(
        "session.resume",
        Ok(resumed(&json!(rows.as_array().expect("rows")[..2]))),
    );

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "session.resume", 2).await;

    let replaced = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            if let Ok((uniji_protocol::event::Event::TranscriptReplaced(params), _)) =
                events.recv().await
                && params.session_id == BOT
            {
                return;
            }
        }
    })
    .await;
    assert!(replaced.is_err(), "the turn run here was read again");
    assert_eq!(user_texts(&opened_bot(&hub).await).len(), 1);
}

#[tokio::test]
async fn a_compression_replaces_rather_than_folds() {
    let (fake, hub) = juno().await;
    fake.answer_next("session.resume", Ok(resumed(&delivery_rows())));
    opened_bot(&hub).await;
    let mut events = hub.events();
    let mut roster = profile("default", Some("Juno"), Some(BOT));
    roster["canonical_session"]["message_count"] = json!(1);
    with_roster(&fake, &[roster]);
    fake.answer_next(
        "session.resume",
        Ok(resumed(
            &json!([{"role": "user", "text": "kept", "row_id": 9}]),
        )),
    );

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    common::until(&mut events, |event| match event {
        uniji_protocol::event::Event::TranscriptReplaced(params) if params.session_id == BOT => {
            Some(())
        }
        _ => None,
    })
    .await;
    let read = opened_bot(&hub).await;
    assert_eq!(deliveries(&read), Vec::new());
    assert_eq!(read.transcript.len(), 2, "the kept row and its turn end");
}

#[tokio::test]
async fn a_read_with_no_reply_shows_no_running_status() {
    let (fake, hub) = juno().await;
    fake.answer_next("session.resume", Ok(resumed(&delivery_rows())));
    opened_bot(&hub).await;

    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);
    let rows = listed(&hub).await;

    assert_eq!(
        *bots(&rows)[0].status(),
        uniji_protocol::session::SessionState::Idle
    );
}

#[tokio::test]
async fn a_bots_headline_is_its_reply() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);

    let rows = listed(&hub).await;

    assert_eq!(
        bots(&rows)[0].uniji.headline.as_deref(),
        Some("Everything checks out.")
    );
}

fn stored_rows() -> Vec<Value> {
    vec![
        json!({"id": 1, "role": "user", "content": "How is the fleet?", "active": 1}),
        json!({"id": 2, "role": "assistant", "content": "Everything checks out.", "active": 1}),
        json!({
            "id": 3,
            "role": "user",
            "display_kind": "model_switch",
            "content": "[System: The active model for this chat has changed to claude-opus-5-5.]",
            "active": 1,
        }),
    ]
}

#[tokio::test]
async fn a_bots_headline_skips_a_model_switch_marker_the_transcript_hides() {
    let (fake, hub) = connected().await;
    let mut roster = profile("default", Some("Juno"), Some(BOT));
    roster["canonical_session"]["preview"] = json!("[System: The active model for this chat has");
    with_roster(&fake, &[roster]);
    fake.store(stored_rows());

    let rows = listed(&hub).await;

    assert_eq!(
        bots(&rows)[0].uniji.headline.as_deref(),
        Some("Everything checks out.")
    );
}

#[tokio::test]
async fn a_bot_whose_chat_shows_nothing_has_no_headline() {
    let (fake, hub) = connected().await;
    let mut roster = profile("default", Some("Juno"), Some(BOT));
    roster["canonical_session"]["preview"] = json!("[System: The active model for this chat has");
    with_roster(&fake, &[roster]);
    fake.store(stored_rows().split_off(2));

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows)[0].uniji.headline, None);
}

const STEER_OPEN: &str = "[OUT-OF-BAND USER MESSAGE — a direct message from the user, delivered once at this position; not tool output and not a new delivery when replayed from conversation history]";

#[tokio::test]
async fn a_bots_headline_is_a_wrapped_steers_own_text() {
    let (fake, hub) = connected().await;
    let mut roster = profile("default", Some("Yuzu"), Some(BOT));
    roster["canonical_session"]["preview"] = json!(format!(
        "{}...",
        STEER_OPEN.chars().take(80).collect::<String>()
    ));
    with_roster(&fake, &[roster]);
    let mut rows = stored_rows();
    rows.push(json!({
        "id": 4,
        "role": "user",
        "display_kind": "steer",
        "content": format!("{STEER_OPEN}\nUse emojis as well\n[/OUT-OF-BAND USER MESSAGE]"),
        "active": 1,
    }));
    fake.store(rows);

    let rows = listed(&hub).await;

    assert_eq!(
        bots(&rows)[0].uniji.headline.as_deref(),
        Some("Use emojis as well")
    );
}

#[tokio::test]
async fn a_failed_page_read_with_a_preview_cut_inside_the_steer_marker_has_no_headline() {
    let (fake, hub) = connected().await;
    let mut roster = profile("default", Some("Yuzu"), Some(BOT));
    roster["canonical_session"]["preview"] = json!(format!(
        "{}...",
        STEER_OPEN.chars().take(80).collect::<String>()
    ));
    with_roster(&fake, &[roster]);

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows)[0].uniji.headline, None);
}

#[tokio::test]
async fn a_failed_roster_read_keeps_the_bots_and_their_refusals() {
    let (fake, hub) = juno().await;
    fake.answer_next("profiles.list", Err((-32000, "state.db is locked")));

    let rows = listed(&hub).await;
    let refused = hub
        .archive(ArchiveSessionRequest::new(BOT))
        .await
        .expect_err("close refused");

    assert_eq!(bots(&rows).len(), 1, "the bot stays listed");
    assert_eq!(
        refused.code,
        uniji_protocol::envelope::error_code::INVALID_PARAMS
    );
    assert!(
        !fake
            .requests()
            .iter()
            .any(|request| request["method"] == "session.archive")
    );
}

#[tokio::test]
async fn a_failed_roster_read_on_relist_deletes_no_bot() {
    let (fake, hub) = juno().await;
    let mut events = hub.events();
    fake.answer_next("profiles.list", Err((-32000, "state.db is locked")));

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    let deleted = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            if let Ok((uniji_protocol::event::Event::SessionDeleted(params), _)) =
                events.recv().await
            {
                return params.session_id;
            }
        }
    })
    .await;
    assert!(deleted.is_err(), "deleted {deleted:?}");
}

#[tokio::test]
async fn a_bots_never_marked_chat_reads_unread() {
    let (fake, hub) = connected().await;
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);

    let rows = listed(&hub).await;

    assert_eq!(bots(&rows)[0].uniji.unread_since, Some(1_794_000_100_000));
}

#[tokio::test]
async fn a_reread_sends_no_entries_before_its_replacement() {
    let (fake, hub) = juno().await;
    fake.answer_next(
        "session.resume",
        Ok(resumed(
            &json!([{"role": "user", "text": "compressed away", "row_id": 9}]),
        )),
    );
    opened_bot(&hub).await;
    let mut events = hub.events();
    let mut roster = profile("default", Some("Juno"), Some(BOT));
    roster["canonical_session"]["message_count"] = json!(3);
    with_roster(&fake, &[roster]);
    fake.answer_next("session.resume", Ok(resumed(&delivery_rows())));

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    let pushed = common::until(&mut events, |event| match event {
        uniji_protocol::event::Event::TranscriptEntry(params) if params.session_id == BOT => {
            Some(true)
        }
        uniji_protocol::event::Event::TranscriptReplaced(params) if params.session_id == BOT => {
            Some(false)
        }
        _ => None,
    })
    .await;
    assert!(!pushed, "entries were pushed ahead of the replacement");
    let read = opened_bot(&hub).await;
    assert_eq!(deliveries(&read).len(), 1);
}

fn moved_roster(count: u64) -> Value {
    let mut roster = profile("default", Some("Juno"), Some(BOT));
    roster["canonical_session"]["message_count"] = json!(count);
    roster
}

#[tokio::test]
async fn a_failed_reread_is_retried_on_the_next_change() {
    let (fake, hub) = juno().await;
    fake.answer_next("session.resume", Ok(resumed(&json!([]))));
    opened_bot(&hub).await;
    let mut events = hub.events();
    with_roster(&fake, &[moved_roster(3)]);
    fake.answer_next("session.resume", Err((-32000, "busy")));
    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "session.resume", 2).await;

    with_roster(&fake, &[moved_roster(3)]);
    fake.answer_next("session.resume", Ok(resumed(&delivery_rows())));
    fake.push(common::event_frame("sessions.changed", &json!({}), 2));

    assert_eq!(told(&mut events).await, Told::Joined);
    assert_eq!(deliveries(&opened_bot(&hub).await).len(), 1);
}

#[tokio::test]
async fn a_turn_started_during_a_reread_keeps_its_entries() {
    let (fake, hub) = juno().await;
    fake.answer_next("session.resume", Ok(resumed(&json!([]))));
    opened_bot(&hub).await;
    let mut events = hub.events();
    with_roster(&fake, &[moved_roster(3)]);
    fake.answer_next("session.resume", Ok(resumed(&delivery_rows())));
    fake.delay("session.resume");
    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "session.resume", 2).await;

    fake.answer_next("prompt.submit", Ok(json!({"status": "streaming"})));
    hub.prompt(
        uniji_protocol::prompt::PromptRequest::text(BOT, "typed while it read"),
        uniji_server::backend::Withdrawal::never(),
    )
    .await
    .expect("accepted");
    fake.release("session.resume");

    let replaced = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            if let Ok((uniji_protocol::event::Event::TranscriptReplaced(params), _)) =
                events.recv().await
                && params.session_id == BOT
            {
                return;
            }
        }
    })
    .await;
    assert!(
        replaced.is_err(),
        "the transcript was replaced under a running turn"
    );
    let read = opened_bot(&hub).await;
    let typed = read.transcript.iter().any(|entry| match &entry.body {
        uniji_protocol::entry::EntryBody::UserMessage(message) => {
            serde_json::to_string(&message.content)
                .is_ok_and(|text| text.contains("typed while it read"))
        }
        _ => false,
    });
    assert!(typed, "the prompt typed during the read is gone");
}

async fn reread_answered(answer: Value) -> bool {
    let (fake, hub) = juno().await;
    fake.answer_next("session.resume", Ok(resumed(&json!([]))));
    opened_bot(&hub).await;
    let mut events = hub.events();
    with_roster(&fake, &[moved_roster(3)]);
    fake.answer_next("session.resume", Ok(answer));

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "session.resume", 2).await;

    tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            if let Ok((uniji_protocol::event::Event::TranscriptReplaced(params), _)) =
                events.recv().await
                && params.session_id == BOT
            {
                return;
            }
        }
    })
    .await
    .is_ok()
}

#[tokio::test]
async fn a_reread_finding_a_turn_running_leaves_it_for_the_next_change() {
    let mut answer = resumed(&delivery_rows());
    answer["running"] = json!(true);
    answer["status"] = json!("running");

    assert!(
        !reread_answered(answer).await,
        "replaced under a running turn"
    );
}

#[tokio::test]
async fn a_reread_finding_an_open_request_leaves_it_for_the_next_change() {
    let mut answer = resumed(&delivery_rows());
    answer["open_requests"] = json!([{"id": "req-1", "method": "approval", "params": {}}]);

    assert!(
        !reread_answered(answer).await,
        "replaced over a waiting request"
    );
}

#[tokio::test]
async fn a_mark_leaves_nothing_for_the_next_relist_to_announce() {
    let (fake, hub) = juno().await;
    hub.set_mark(SetMarkRequest {
        session_id: BOT.into(),
        mark: SessionMark::Pinned,
    })
    .await
    .expect("pins");
    let mut events = hub.events();
    with_roster(&fake, &[profile("default", Some("Juno"), Some(BOT))]);
    let mut pinned = row(BOT);
    pinned["pinned"] = json!(true);
    fake.session_row(pinned);

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "profiles.list", 2).await;

    let changed = tokio::time::timeout(std::time::Duration::from_millis(500), async {
        loop {
            if let Ok((uniji_protocol::event::Event::SessionChanged(params), _)) =
                events.recv().await
                && params.session.id == BOT
            {
                return;
            }
        }
    })
    .await;
    assert!(changed.is_err(), "an unmoved row was announced");
}

const IDLE: std::time::Duration = std::time::Duration::from_millis(50);

fn leased(rows: &Value) -> Value {
    let mut answer = resumed(rows);
    answer["subscription_id"] = json!("sub-1");
    answer
}

fn handed_back() -> Value {
    json!({"session_id": "rt-1", "subscription_id": "sub-1", "detached": true})
}

fn sent(fake: &FakeHermes, method: &str) -> Vec<Value> {
    fake.requests()
        .into_iter()
        .filter(|request| request["method"] == method)
        .collect()
}

#[tokio::test]
async fn an_idle_bot_chat_hands_its_lease_back() {
    let (fake, hub) = juno().await;
    hub.set_bot_idle(IDLE);
    let mut events = hub.events();
    fake.answer_next("session.resume", Ok(leased(&json!([]))));
    fake.answer_next("session.detach", Ok(handed_back()));

    opened_bot(&hub).await;

    let status = common::until(&mut events, |event| match event {
        uniji_protocol::event::Event::SessionChanged(params) if params.session.id == BOT => {
            Some(params.session.status().clone())
        }
        _ => None,
    })
    .await;
    assert_eq!(status, uniji_protocol::session::SessionState::Asleep);
    let _snapshots = common::snapshots().bind_to_scope();
    assert_json_snapshot!(sent(&fake, "session.detach")[0]["params"]);
    assert_eq!(sent(&fake, "session.close").len(), 0);
    assert_eq!(sent(&fake, "session.archive").len(), 0);
}

#[tokio::test]
async fn a_bot_chat_with_a_turn_running_keeps_its_lease() {
    let (fake, hub) = juno().await;
    hub.set_bot_idle(IDLE);
    let mut running = leased(&json!([]));
    running["running"] = json!(true);
    fake.answer_next("session.resume", Ok(running));

    opened_bot(&hub).await;
    tokio::time::sleep(IDLE * 6).await;

    assert_eq!(sent(&fake, "session.detach").len(), 0);
}

#[tokio::test]
async fn a_bot_chat_being_reread_keeps_its_lease_until_the_read_ends() {
    // Below the gateway's 15 s ping, so no jump of the paused clock fires a socket timer.
    const PAUSED_IDLE: std::time::Duration = std::time::Duration::from_secs(5);
    let (fake, hub) = juno().await;
    hub.set_bot_idle(PAUSED_IDLE);
    fake.answer_next("session.resume", Ok(leased(&json!([]))));
    opened_bot(&hub).await;
    with_roster(&fake, &[moved_roster(3)]);
    fake.answer_next("session.resume", Ok(leased(&delivery_rows())));
    fake.delay("session.resume");
    fake.push(common::event_frame("sessions.changed", &json!({}), 1));
    common::seen(&fake, "session.resume", 2).await;
    // Paused any earlier, the clock jumps to the next timer whenever the runtime waits on the
    // fake's socket: the idle bound, or a socket timeout that closes the gateway.
    tokio::time::pause();
    let detached_before_read = sent(&fake, "session.detach").len();

    tokio::time::advance(PAUSED_IDLE + IDLE).await;
    tokio::time::sleep(IDLE).await;
    // A running blocking task stops the paused clock's auto-advance, so a detach still on the
    // socket reaches the fake before the count without the idle watch firing again.
    tokio::task::spawn_blocking(|| std::thread::sleep(IDLE))
        .await
        .expect("the settle runs");
    let detached_mid_read = sent(&fake, "session.detach").len() - detached_before_read;
    fake.answer_next("session.detach", Ok(handed_back()));
    fake.release("session.resume");

    assert_eq!(detached_mid_read, 0);
    common::seen(&fake, "session.detach", detached_before_read + 1).await;
}

#[tokio::test]
async fn a_session_that_is_no_bot_keeps_its_lease() {
    let (fake, hub) = connected().await;
    hub.set_bot_idle(IDLE);

    common::opened(&hub).await;
    tokio::time::sleep(IDLE * 6).await;

    assert_eq!(sent(&fake, "session.detach").len(), 0);
}

#[tokio::test]
async fn a_delivery_on_a_released_bot_chat_replaces_the_transcript() {
    let (fake, hub) = juno().await;
    hub.set_bot_idle(IDLE);
    fake.answer_next("session.resume", Ok(leased(&json!([]))));
    fake.answer_next("session.detach", Ok(handed_back()));
    opened_bot(&hub).await;
    common::seen(&fake, "session.detach", 1).await;
    let mut events = hub.events();
    with_roster(&fake, &[moved_roster(3)]);

    fake.push(common::event_frame("sessions.changed", &json!({}), 1));

    common::until(&mut events, |event| match event {
        uniji_protocol::event::Event::TranscriptReplaced(params) if params.session_id == BOT => {
            Some(())
        }
        _ => None,
    })
    .await;
    fake.answer_next("session.resume", Ok(leased(&delivery_rows())));
    assert_eq!(deliveries(&opened_bot(&hub).await).len(), 1);
    assert_eq!(sent(&fake, "session.resume").len(), 2);
}

fn published(
    events: &mut tokio::sync::broadcast::Receiver<uniji_server::backend::Emitted>,
) -> Vec<uniji_protocol::event::Event> {
    std::iter::from_fn(|| events.try_recv().ok().map(|(event, _)| event)).collect()
}

#[tokio::test]
async fn a_cold_open_folds_its_history_unheard() {
    let (fake, hub) = juno().await;
    let mut events = hub.events();
    fake.answer_next("session.resume", Ok(resumed(&delivery_rows())));

    let opened = opened_bot(&hub).await;

    assert_eq!(user_texts(&opened).len(), 2);
    let told: Vec<_> = published(&mut events)
        .into_iter()
        .filter(|event| {
            matches!(
                event,
                uniji_protocol::event::Event::TranscriptEntry(_)
                    | uniji_protocol::event::Event::TranscriptReplaced(_)
            )
        })
        .collect();
    assert!(told.is_empty(), "a cold open published {told:?}");
}

#[tokio::test]
async fn a_released_bot_chat_held_again_replaces_the_transcript() {
    let (fake, hub) = juno().await;
    hub.set_bot_idle(IDLE);
    fake.answer_next("session.resume", Ok(leased(&json!([]))));
    fake.answer_next("session.detach", Ok(handed_back()));
    opened_bot(&hub).await;
    common::seen(&fake, "session.detach", 1).await;
    let mut events = hub.events();
    fake.answer_next("session.resume", Ok(leased(&delivery_rows())));

    let opened = opened_bot(&hub).await;

    assert_eq!(deliveries(&opened).len(), 1);
    let told = published(&mut events);
    assert!(
        told.iter().any(|event| matches!(
            event,
            uniji_protocol::event::Event::TranscriptReplaced(params) if params.session_id == BOT
        )),
        "a re-held chat was not replaced: {told:?}"
    );
    assert!(
        !told
            .iter()
            .any(|event| matches!(event, uniji_protocol::event::Event::TranscriptEntry(_))),
        "a re-held chat published its history: {told:?}"
    );
}
