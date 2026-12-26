//! hydra-acp restarting, or hanging, under a translator that holds sessions.

use std::sync::Arc;
use std::time::{Duration, Instant};
use uniji_protocol::initialize::InitializeRequestExt;

use serde_json::{Value, json};
use tokio::sync::broadcast;
use uniji_hydra_acp::testing::FakeHydra;
use uniji_hydra_acp::{Delivery, Hub, Liveness, Pipe, open_pipe};
use uniji_protocol::backend::BackendLink;
use uniji_protocol::envelope::error_code;
use uniji_protocol::event::Event;
use uniji_protocol::initialize::{Implementation, InitializeRequest};
use uniji_protocol::prompt::{PromptRequest, PromptRequestExt, STOP_ERROR};
use uniji_protocol::session::{
    ListSessionsRequest, ListSessionsResponse, OpenSessionRequest, OpenSessionResponse,
};
use uniji_server::backend::{Backend, Emitted};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::upstream_link::UpstreamLink;

const TOKEN: &str = "secret";
const SESSION: &str = "hydra_session_1";

async fn call(pipe: &mut Pipe, id: u64, method: &str, params: Value) -> (Value, Vec<Value>) {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    pipe.send(request.to_string()).expect("open");
    let mut heard = Vec::new();
    loop {
        let frame = next_frame(pipe).await;
        if frame["id"] == id {
            return (frame, heard);
        }
        heard.push(frame);
    }
}

/// Makes the session active on the pipe, as a client must before prompting it.
async fn resumed(pipe: &mut Pipe, id: u64) {
    let (resumed, _) = call(pipe, id, "session/resume", json!({"sessionId": SESSION})).await;
    assert!(resumed.get("result").is_some(), "{resumed}");
}

async fn next_frame(pipe: &mut Pipe) -> Value {
    let delivery = tokio::time::timeout(Duration::from_secs(5), pipe.next())
        .await
        .expect("a frame");
    let Delivery::Frame(text) = delivery else {
        panic!("the pipe closed: {delivery:?}")
    };
    serde_json::from_str(&text).expect("json")
}

fn is_whole_entry(frame: &Value) -> bool {
    frame["method"] == "session/update" && frame["params"]["_meta"]["sh.uniji/entry"]["op"] == "add"
}

async fn until_turn_end(events: &mut broadcast::Receiver<Emitted>, within: Duration) -> String {
    tokio::time::timeout(within, async {
        loop {
            if let Some(ended) = events.recv().await.expect("received").0.turn_end() {
                return ended.stop_reason.clone().expect("a stop reason");
            }
        }
    })
    .await
    .expect("the turn ended in time")
}

async fn eventually<F: Future<Output = bool>>(mut check: impl FnMut() -> F) {
    let waited = tokio::time::timeout(Duration::from_secs(10), async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(waited.is_ok(), "the condition never held");
}

async fn running_turn(hub: &Hub) {
    hub.open_session(
        OpenSessionRequest {
            session_id: SESSION.to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    hub.prompt(PromptRequest::text(SESSION, "hello"))
        .await
        .expect("accepted");
}

#[tokio::test]
async fn a_restart_mid_turn_ends_the_turn_on_the_pipe_saying_the_connection_was_lost() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let mut pipe = open_pipe(&hydra.url, TOKEN).await.expect("opens");
    let initialize = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");
    call(&mut pipe, 1, "initialize", initialize).await;
    call(
        &mut pipe,
        2,
        "_sh.uniji/session/open",
        json!({"sessionId": SESSION}),
    )
    .await;
    resumed(&mut pipe, 20).await;
    let prompt = serde_json::to_value(PromptRequest::text(SESSION, "hello")).expect("serialises");
    let (accepted, _) = call(&mut pipe, 3, "session/prompt", prompt).await;
    assert!(accepted["result"].is_object(), "{accepted}");

    hydra.go_down();
    hydra.come_back();
    let mut heard = Vec::new();
    let ended = loop {
        let frame = next_frame(&mut pipe).await;
        if frame["method"] == "session/update"
            && frame["params"]["update"]["sessionUpdate"] == "state_update"
            && frame["params"]["update"]["state"] == "idle"
        {
            break frame;
        }
        heard.push(frame);
    };

    assert_eq!(ended["params"]["sessionId"], SESSION, "{ended}");
    assert_eq!(
        ended["params"]["update"]["stopReason"], STOP_ERROR,
        "{ended}"
    );
    assert_eq!(
        ended.pointer("/params/update/error/code"),
        Some(&json!(error_code::AGENT_UNAVAILABLE)),
        "{ended}"
    );
    assert!(
        heard.iter().all(|frame| frame["method"] != "turn_end"),
        "{heard:?}"
    );
    let error = heard
        .iter()
        .find(|frame| {
            is_whole_entry(frame)
                && frame.pointer("/params/update/sessionUpdate") == Some(&json!("_sh.uniji/error"))
        })
        .unwrap_or_else(|| panic!("no _sh.uniji/error entry ahead of the turn end: {heard:?}"));
    let message = error
        .pointer("/params/update/message")
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert!(
        message.contains("connection to hydra-acp was lost"),
        "{error}"
    );
}

#[tokio::test]
async fn a_hung_upstream_is_given_up_within_the_silence_bound() {
    let liveness = Liveness {
        ping_every: Duration::from_millis(100),
        silent_for: Duration::from_millis(400),
        resume_within: Duration::from_millis(1000),
    };
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect_with(&hydra.url, TOKEN, liveness)
        .await
        .expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();

    tokio::time::sleep(liveness.silent_for * 3).await;
    assert_eq!(hydra.connections(), 1, "a live, quiet hydra was given up");
    assert_eq!(
        hydra.attaches().len(),
        1,
        "a live, quiet hydra was given up"
    );

    hydra.hang();
    let hung_at = Instant::now();
    let stop_reason = until_turn_end(&mut events, Duration::from_secs(5)).await;
    let ended_after = hung_at.elapsed();

    assert_eq!(stop_reason, STOP_ERROR);
    let bound = liveness.silent_for * 2 + liveness.resume_within + liveness.ping_every * 2;
    assert!(
        ended_after <= bound,
        "a turn under a hung hydra ended only after {ended_after:?}"
    );
}

#[tokio::test]
async fn a_prompt_sent_while_a_hung_upstream_is_replaced_fails_rather_than_waiting() {
    let liveness = Liveness {
        ping_every: Duration::from_millis(100),
        silent_for: Duration::from_millis(400),
        resume_within: Duration::from_millis(1000),
    };
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect_with(&hydra.url, TOKEN, liveness)
        .await
        .expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();
    hydra.hang();
    until_turn_end(&mut events, Duration::from_secs(5)).await;

    let prompted = tokio::time::timeout(
        Duration::from_secs(2),
        hub.prompt(PromptRequest::text(SESSION, "again")),
    )
    .await
    .expect("answered at once");

    assert!(prompted.is_err(), "{prompted:?}");
}

#[tokio::test]
async fn the_default_bound_is_fifteen_seconds_of_silence_with_a_ping_every_five() {
    let liveness = Liveness::default();
    assert_eq!(liveness.ping_every, Duration::from_secs(5));
    assert_eq!(liveness.silent_for, Duration::from_secs(15));
    assert_eq!(liveness.resume_within, Duration::from_secs(60));
}

async fn transcript_kinds(hub: &Hub) -> Vec<&'static str> {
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
    let opened: OpenSessionResponse =
        serde_json::from_value(opened).expect("a session/open result");
    opened
        .transcript
        .iter()
        .map(|entry| entry.body.session_update())
        .collect()
}

async fn reattached(hydra: &FakeHydra, attaches: usize) {
    eventually(|| async { hydra.attaches().len() >= attaches }).await;
}

#[tokio::test]
async fn a_turn_running_through_a_drop_ends_when_hydra_ends_it() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();

    hydra.drop_connections();
    reattached(&hydra, 2).await;
    let early = tokio::time::timeout(
        Duration::from_millis(300),
        until_turn_end(&mut events, Duration::from_secs(5)),
    )
    .await;
    assert!(
        early.is_err(),
        "the turn ended while hydra still ran it: {early:?}"
    );
    hydra.end_turn(SESSION, "end_turn");

    assert_eq!(
        until_turn_end(&mut events, Duration::from_secs(5)).await,
        "end_turn"
    );
    assert_eq!(
        transcript_kinds(&hub).await,
        ["user_message", "agent_message", "_sh.uniji/turn_end"]
    );
}

#[tokio::test]
async fn a_turn_that_ended_while_the_connection_was_down_is_ended_by_the_replay() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();

    hydra.drop_connections();
    hydra.end_turn(SESSION, "end_turn");

    assert_eq!(
        until_turn_end(&mut events, Duration::from_secs(5)).await,
        "end_turn"
    );
    assert_eq!(
        transcript_kinds(&hub).await,
        ["user_message", "agent_message", "_sh.uniji/turn_end"]
    );
}

fn turn_ends(kinds: &[&str]) -> usize {
    kinds
        .iter()
        .filter(|kind| **kind == "_sh.uniji/turn_end")
        .count()
}

#[tokio::test]
async fn a_drop_before_the_prompt_reply_leaves_the_turn_to_the_new_clients_turn_complete() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();

    hydra.drop_connections();
    reattached(&hydra, 2).await;
    hydra.end_turn(SESSION, "end_turn");

    assert_eq!(
        until_turn_end(&mut events, Duration::from_secs(5)).await,
        "end_turn"
    );
    assert_eq!(turn_ends(&transcript_kinds(&hub).await), 1);
}

#[tokio::test]
async fn a_drop_just_after_the_prompt_reply_ends_the_turn_once() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();

    hydra.end_turn(SESSION, "end_turn");
    hydra.drop_connections();
    reattached(&hydra, 2).await;

    assert_eq!(
        until_turn_end(&mut events, Duration::from_secs(5)).await,
        "end_turn"
    );
    assert_eq!(
        tokio::time::timeout(
            Duration::from_millis(300),
            until_turn_end(&mut events, Duration::from_secs(5))
        )
        .await
        .ok(),
        None,
        "a second turn end followed"
    );
    assert_eq!(turn_ends(&transcript_kinds(&hub).await), 1);
}

#[tokio::test]
async fn a_client_that_missed_the_turn_end_is_handed_an_idle_session_on_resubscribing() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();

    hydra.end_turn(SESSION, "end_turn");
    until_turn_end(&mut events, Duration::from_secs(5)).await;
    drop(events);
    let resubscribed = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.to_string(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opens");

    assert_eq!(resubscribed["state"], "idle", "{resubscribed}");
}

#[tokio::test]
async fn a_prompt_queued_through_a_drop_is_answered_when_it_starts_and_recorded_once() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    hub.open_session(
        OpenSessionRequest {
            session_id: SESSION.to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");
    hydra.hold_prompts(SESSION);
    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move { hub.prompt(PromptRequest::text(SESSION, "later")).await })
    };
    let mut prompting = Box::pin(prompting);
    let early = tokio::time::timeout(Duration::from_millis(300), &mut prompting).await;
    assert!(early.is_err(), "answered while hydra still held it queued");
    let mut events = hub.events();

    hydra.drop_connections();
    reattached(&hydra, 2).await;
    hydra.release(SESSION);

    let accepted = tokio::time::timeout(Duration::from_secs(5), prompting)
        .await
        .expect("answered once started")
        .expect("joined")
        .expect("accepted");
    assert_eq!(accepted["messageId"], "msg_1");
    assert_eq!(
        until_turn_end(&mut events, Duration::from_secs(5)).await,
        "end_turn"
    );
    assert_eq!(
        transcript_kinds(&hub).await,
        ["user_message", "agent_message", "_sh.uniji/turn_end"]
    );
}

#[tokio::test]
async fn a_prompt_dropped_before_hydra_names_it_fails_at_once_and_records_nothing() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let mut pipe = open_pipe(&hydra.url, TOKEN).await.expect("opens");
    let initialize = serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
        "uniji-test",
        "0.0.0",
    )))
    .expect("serialises");
    call(&mut pipe, 1, "initialize", initialize).await;
    call(
        &mut pipe,
        2,
        "_sh.uniji/session/open",
        json!({"sessionId": SESSION}),
    )
    .await;
    resumed(&mut pipe, 20).await;
    hydra.lose_prompts(SESSION);
    let prompt = serde_json::to_value(PromptRequest::text(SESSION, "lost")).expect("serialises");
    let request = json!({"jsonrpc": "2.0", "id": 3, "method": "session/prompt", "params": prompt});
    pipe.send(request.to_string()).expect("open");
    eventually(|| async { hydra.lost_prompts() == 1 }).await;

    hydra.drop_connections();
    let mut heard = Vec::new();
    let answered = tokio::time::timeout(Duration::from_secs(1), async {
        loop {
            let frame = next_frame(&mut pipe).await;
            if frame["id"] == 3 {
                return frame;
            }
            heard.push(frame);
        }
    })
    .await
    .expect("answered at once");
    let (reopened, after) = call(
        &mut pipe,
        4,
        "_sh.uniji/session/open",
        json!({"sessionId": SESSION}),
    )
    .await;
    heard.extend(after);

    let message = answered
        .pointer("/error/message")
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("answered without an error: {answered}"));
    assert!(
        message.contains("closed before the prompt started"),
        "{answered}"
    );
    let entries = heard
        .iter()
        .filter(|frame| is_whole_entry(frame))
        .collect::<Vec<_>>();
    assert!(entries.is_empty(), "{entries:?}");
    assert_eq!(reopened["result"]["transcript"], json!([]), "{reopened}");
    assert_eq!(reopened["result"]["state"], "idle", "{reopened}");
}

#[tokio::test]
async fn a_prompt_dropped_behind_a_running_turn_fails_at_once_and_records_nothing() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    running_turn(&hub).await;
    hydra.lose_prompts(SESSION);
    let prompting = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move { hub.prompt(PromptRequest::text(SESSION, "lost")).await })
    };
    eventually(|| async { hydra.lost_prompts() == 1 }).await;

    hydra.drop_connections();
    let prompted = tokio::time::timeout(Duration::from_secs(1), prompting)
        .await
        .expect("answered at once")
        .expect("joined");

    assert!(prompted.is_err(), "{prompted:?}");
    reattached(&hydra, 2).await;
    assert_eq!(
        transcript_kinds(&hub).await,
        ["user_message", "agent_message"]
    );
}

/// No ping or silence bound fires inside a test; only `resume_within` does.
const SHORT_RESUME: Liveness = Liveness {
    ping_every: Duration::from_secs(3600),
    silent_for: Duration::from_secs(7200),
    resume_within: Duration::from_millis(300),
};

#[tokio::test]
async fn a_cut_off_turn_no_reattach_settles_ends_within_the_resume_bound_with_the_link_up() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect_with(&hydra.url, TOKEN, SHORT_RESUME)
        .await
        .expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();
    hydra.hold_attaches();

    let dropped_at = Instant::now();
    hydra.drop_connections();
    let stop_reason = until_turn_end(&mut events, Duration::from_secs(5)).await;

    assert_eq!(stop_reason, STOP_ERROR);
    assert_eq!(hydra.connections(), 1, "the link is back");
    assert!(
        dropped_at.elapsed() >= SHORT_RESUME.resume_within,
        "ended {:?} after the drop, before the bound",
        dropped_at.elapsed()
    );
}

#[tokio::test]
async fn a_cut_off_turn_ends_on_the_links_return_when_the_app_was_away_past_the_bound() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    hydra.stall_turns(SESSION);
    let hub = Hub::connect_with(&hydra.url, TOKEN, SHORT_RESUME)
        .await
        .expect("connects");
    running_turn(&hub).await;
    let mut events = hub.events();
    hydra.hold_attaches();
    hydra.go_down();
    tokio::time::sleep(SHORT_RESUME.resume_within * 3).await;

    hydra.come_back();
    let stop_reason = until_turn_end(&mut events, Duration::from_secs(10)).await;

    assert_eq!(stop_reason, STOP_ERROR);
}

fn row(id: &str) -> Value {
    json!({
        "sessionId": id,
        "agentId": "claude-acp",
        "cwd": "/work",
        "title": format!("title of {id}"),
        "status": "cold",
        "busy": false,
        "awaitingInput": false,
        "attachedClients": 0,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    })
}

async fn listed_ids(hub: &Hub) -> Vec<String> {
    let reply = hub
        .list_sessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        )
        .await
        .expect("listed");
    let listed: ListSessionsResponse =
        serde_json::from_value(reply).expect("a session/list result");
    listed
        .sessions
        .into_iter()
        .map(|session| session.id)
        .collect()
}

#[tokio::test]
async fn a_row_removed_while_hydra_was_down_is_gone_after_the_reconnect() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.put_row(row("kept"));
    hydra.put_row(row("vanished"));
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    let mut ids = listed_ids(&hub).await;
    ids.sort();
    assert_eq!(ids, ["kept", "vanished"]);
    let mut events = hub.events();

    hydra.go_down();
    hydra.remove_row_unannounced("vanished");
    hydra.come_back();

    eventually(|| {
        let hub = Arc::clone(&hub);
        async move { listed_ids(&hub).await == ["kept"] }
    })
    .await;
    let deleted = std::iter::from_fn(|| events.try_recv().ok()).any(|(event, _)| {
        matches!(event, Event::SessionDeleted(deleted) if deleted.session_id == "vanished")
    });
    assert!(deleted, "no session/deleted for the vanished row");
    let whole_reads = hydra.polls().iter().filter(|since| since.is_none()).count();
    assert_eq!(whole_reads, 2, "{:?}", hydra.polls());
}

#[tokio::test]
async fn the_link_reads_reconnecting_while_hydra_is_down_and_live_once_it_is_back() {
    let hydra = FakeHydra::start(TOKEN).await;
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    let link = hub.upstream_link().expect("a gauge");
    assert_eq!(link.borrow().link, BackendLink::Live);

    hydra.go_down();
    eventually(|| {
        let link = link.clone();
        async move { link.borrow().link == BackendLink::Reconnecting }
    })
    .await;
    assert!(link.borrow().reason.is_some());

    hydra.come_back();
    eventually(|| {
        let link = link.clone();
        async move { *link.borrow() == UpstreamLink::live() }
    })
    .await;
}

#[tokio::test]
async fn a_session_whose_reattach_failed_attaches_again_on_its_next_prompt() {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session(SESSION);
    let hub = Hub::connect(&hydra.url, TOKEN).await.expect("connects");
    hub.open_session(
        OpenSessionRequest {
            session_id: SESSION.to_string(),
            limit: None,
        },
        &SnapshotHold::none(),
    )
    .await
    .expect("opens");

    hydra.refuse_next_attach();
    hydra.drop_connections();
    reattached(&hydra, 2).await;
    hub.prompt(PromptRequest::text(SESSION, "after"))
        .await
        .expect("accepted");

    assert_eq!(hydra.attaches().len(), 3, "{:?}", hydra.attaches());
}
