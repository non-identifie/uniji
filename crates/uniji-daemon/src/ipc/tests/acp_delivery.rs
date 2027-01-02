//! What a connection hears over the wire, ACP client or Uniji, through resume replays and config.

use super::*;

fn says(frame: &Value, text: &str) -> bool {
    frame["method"] == "session/update" && frame.to_string().contains(text)
}

async fn prompted(wire: &mut Wire, id: u64, session_id: &str, text: &str) -> Vec<Value> {
    wire.send(json!({"jsonrpc": "2.0", "id": id, "method": method::PROMPT,
        "params": {"sessionId": session_id, "prompt": [{"type": "text", "text": text}]}}))
        .await;
    wire.read_until("the prompt's turn to end", |frames| {
        answers(frames, id).is_some()
            && frames.iter().any(|frame| {
                frame["params"]["sessionId"] == session_id
                    && frame["params"]["update"]["sessionUpdate"] == "state_update"
                    && frame["params"]["update"]["stopReason"].is_string()
            })
    })
    .await
}

async fn created(wire: &mut Wire, id: u64) -> String {
    wire.send(
        json!({"jsonrpc": "2.0", "id": id, "method": method::NEW_SESSION,
        "params": {"_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}}),
    )
    .await;
    let frames = wire
        .read_until("the new session", |frames| answers(frames, id).is_some())
        .await;
    let reply = &frames[answers(&frames, id).expect("answered")];
    reply["result"]["sessionId"]
        .as_str()
        .expect("a session id")
        .to_owned()
}

async fn quiet(wire: &mut Wire) -> Vec<Value> {
    let mut frames = Vec::new();
    while let Some(frame) = wire
        .next_within(std::time::Duration::from_millis(300))
        .await
    {
        frames.push(frame);
    }
    frames
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acp_client_hears_a_session_from_its_resume_to_its_close() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let mut uniji = Wire::open(&state).await;
    let mut acp = Wire::open_acp(&state).await;

    let session_id = created(&mut uniji, 2).await;
    let first = prompted(&mut uniji, 3, &session_id, "first-prompt").await;
    assert!(first.iter().any(|frame| says(frame, "first-prompt")));
    assert!(
        first
            .iter()
            .any(|frame| frame["method"] == "_sh.uniji/session/changed"),
        "a Uniji client still reads the sessions topic: {first:#?}"
    );
    assert_eq!(quiet(&mut acp).await, Vec::<Value>::new());

    acp.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
        "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
        .await;
    let resumed = acp
        .read_until("the resume reply", |frames| answers(frames, 2).is_some())
        .await;
    let reply = answers(&resumed, 2).expect("answered");
    assert!(resumed[reply].get("result").is_some(), "{resumed:#?}");
    assert!(
        resumed[..reply]
            .iter()
            .any(|frame| says(frame, "first-prompt")),
        "the replay precedes the reply: {resumed:#?}"
    );

    prompted(&mut uniji, 4, &session_id, "second-prompt").await;
    let live = acp
        .read_until("the second prompt", |frames| {
            frames.iter().any(|frame| says(frame, "second-prompt"))
        })
        .await;
    let live = [live, quiet(&mut acp).await].concat();
    assert!(
        live.iter().all(|frame| frame["method"] == "session/update"
            && frame["params"]["sessionId"] == session_id),
        "only the resumed session's updates: {live:#?}"
    );

    acp.send(json!({"jsonrpc": "2.0", "id": 3, "method": method::CLOSE,
        "params": {"sessionId": session_id}}))
        .await;
    acp.read_until("the close reply", |frames| answers(frames, 3).is_some())
        .await;
    quiet(&mut acp).await;
    prompted(&mut uniji, 5, &session_id, "third-prompt").await;
    assert_eq!(quiet(&mut acp).await, Vec::<Value>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acp_client_s_escaped_resume_and_close_still_set_up_and_end_delivery() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let mut uniji = Wire::open(&state).await;
    let mut acp = Wire::open_acp(&state).await;
    let session_id = created(&mut uniji, 2).await;

    let resume = format!(
        r#"{{"jsonrpc":"2.0","id":2,"method":"session/\u0072esume","params":{{"sessionId":"{session_id}"}}}}"#
    );
    acp.send_raw(&resume).await;
    acp.read_until("the resume reply", |frames| answers(frames, 2).is_some())
        .await;
    prompted(&mut uniji, 3, &session_id, "heard-prompt").await;
    acp.read_until("the prompt", |frames| {
        frames.iter().any(|frame| says(frame, "heard-prompt"))
    })
    .await;

    let close = format!(
        r#"{{"jsonrpc":"2.0","id":3,"method":"session/\u0063lose","params":{{"sessionId":"{session_id}"}}}}"#
    );
    acp.send_raw(&close).await;
    acp.read_until("the close reply", |frames| answers(frames, 3).is_some())
        .await;
    quiet(&mut acp).await;
    prompted(&mut uniji, 4, &session_id, "unheard-prompt").await;
    assert_eq!(quiet(&mut acp).await, Vec::<Value>::new());
}

fn modes_adapter(modes: &crate::testing::ModeLog) -> Vec<(String, crate::adapter::AdapterRunner)> {
    vec![(
        "stub".to_string(),
        crate::testing::modes_stub_runner("stub-session", modes.clone()),
    )]
}

fn mode_starting_at(value: &str) -> Value {
    json!([{"configId": crate::config::MODE_CONFIG_ID, "type": "id", "value": value}])
}

fn mode_in(result: &Value) -> Option<&str> {
    result["configOptions"]
        .as_array()?
        .iter()
        .find(|option| option["configId"] == crate::config::MODE_CONFIG_ID)?["currentValue"]
        .as_str()
}

fn is_config_update(frame: &Value) -> bool {
    frame["params"]["update"]["sessionUpdate"] == "config_option_update"
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_starting_value_list_acp_fails_whole_is_refused_and_starts_nothing() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let modes = crate::testing::ModeLog::new();
    let (state, _events) = harness_at(dir.path().to_path_buf(), modes_adapter(&modes));
    let mut acp = Wire::open_acp(&state).await;
    let refused = [
        json!([{"configId": "mode", "type": "id"}]),
        json!([{"configId": "mode", "type": "boolean", "value": "plan"}]),
        json!([{"configId": "mode", "type": "id", "value": "plan"},
               {"configId": "mode", "type": "id", "value": "normal"}]),
    ];
    for (id, config_options) in (2u64..).zip(refused) {
        acp.send(
            json!({"jsonrpc": "2.0", "id": id, "method": method::NEW_SESSION,
            "params": {"configOptions": config_options,
                       "_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}}),
        )
        .await;
        let frames = acp
            .read_until("the refusal", |frames| answers(frames, id).is_some())
            .await;
        let reply = &frames[answers(&frames, id).expect("answered")];
        assert_eq!(
            reply["error"]["code"],
            error_code::INVALID_PARAMS,
            "{reply}"
        );
    }
    assert!(state.sessions.lock().await.is_empty());
    assert_eq!(modes.selected(), Vec::<String>::new());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acp_client_hears_no_config_update_for_the_values_it_started_with() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let modes = crate::testing::ModeLog::new();
    let (state, _events) = harness_at(dir.path().to_path_buf(), modes_adapter(&modes));
    let mut acp = Wire::open_acp(&state).await;
    acp.send(
        json!({"jsonrpc": "2.0", "id": 2, "method": method::NEW_SESSION,
        "params": {"configOptions": mode_starting_at(crate::testing::MODES[1].0),
                   "_meta": {"sh.uniji/sessionNew": {"agent": "stub"}}}}),
    )
    .await;
    let frames = acp
        .read_until("the new session", |frames| answers(frames, 2).is_some())
        .await;
    let reply = &frames[answers(&frames, 2).expect("answered")];
    assert_eq!(mode_in(&reply["result"]), Some(crate::testing::MODES[1].0));
    assert_eq!(
        modes.selected(),
        vec![crate::testing::MODES[1].0.to_string()]
    );
    let heard = [frames.clone(), quiet(&mut acp).await].concat();
    assert!(!heard.iter().any(is_config_update), "{heard:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_resume_takes_its_values_before_its_replay_and_tells_the_others() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let modes = crate::testing::ModeLog::new();
    let (state, _events) = harness_at(dir.path().to_path_buf(), modes_adapter(&modes));
    let mut uniji = Wire::open(&state).await;
    let session_id = created(&mut uniji, 2).await;
    prompted(&mut uniji, 3, &session_id, "first-prompt").await;
    quiet(&mut uniji).await;

    let mut acp = Wire::open_acp(&state).await;
    acp.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
        "params": {"sessionId": session_id, "replayFrom": {"type": "start"},
                   "configOptions": mode_starting_at(crate::testing::MODES[1].0)}}))
        .await;
    let first = acp
        .next_within(std::time::Duration::from_secs(10))
        .await
        .expect("the replay");
    assert_eq!(first["method"], "session/update", "{first}");
    assert_eq!(
        modes.selected(),
        vec![crate::testing::MODES[1].0.to_string()],
        "the value is taken before the replay starts"
    );
    let frames = acp
        .read_until("the resume reply", |frames| answers(frames, 2).is_some())
        .await;
    let reply = &frames[answers(&frames, 2).expect("answered")];
    assert_eq!(mode_in(&reply["result"]), Some(crate::testing::MODES[1].0));
    let heard = [vec![first], frames.clone(), quiet(&mut acp).await].concat();
    assert!(!heard.iter().any(is_config_update), "{heard:#?}");
    assert!(
        quiet(&mut uniji).await.iter().any(is_config_update),
        "another connection hears the change"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_acp_client_hears_the_session_it_created_and_no_other() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let mut uniji = Wire::open(&state).await;
    let mut acp = Wire::open_acp(&state).await;

    let own = created(&mut acp, 2).await;
    let other = created(&mut uniji, 2).await;
    prompted(&mut uniji, 3, &other, "other-prompt").await;
    let heard = prompted(&mut acp, 3, &own, "own-prompt").await;
    let heard = [heard, quiet(&mut acp).await].concat();
    assert!(heard.iter().any(|frame| says(frame, "own-prompt")));
    assert!(
        heard
            .iter()
            .filter(|frame| frame.get("method").is_some())
            .all(|frame| frame["params"]["sessionId"] == own.as_str()),
        "{heard:#?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_uniji_client_that_subscribed_reads_what_it_read_before() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let mut uniji = Wire::open(&state).await;
    let mut listing = Wire::open(&state).await;
    listing
        .send(
            json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
            "params": {"topic": "sessions"}}),
        )
        .await;
    listing
        .read_until("the subscription", |frames| answers(frames, 2).is_some())
        .await;

    let session_id = created(&mut uniji, 2).await;
    prompted(&mut uniji, 3, &session_id, "first-prompt").await;
    let listed = quiet(&mut listing).await;
    assert!(
        listed
            .iter()
            .any(|frame| frame["method"] == "_sh.uniji/session/changed")
    );
    assert!(
        listed
            .iter()
            .all(|frame| frame["method"] != "session/update"),
        "{listed:#?}"
    );
}

fn seq_of(frame: &Value) -> Option<u64> {
    frame["result"]["seq"]
        .as_u64()
        .or_else(|| frame["result"]["_meta"]["sh.uniji/sessionList"]["seq"].as_u64())
        .or_else(|| frame["params"]["_meta"]["sh.uniji/seq"]["seq"].as_u64())
}

/// Whether the reply to `id` has arrived, followed by an event at `seq`.
fn answered_then_seq(frames: &[Value], id: u64, seq: u64) -> bool {
    answers(frames, id).is_some_and(|reply| {
        frames[reply + 1..]
            .iter()
            .any(|frame| seq_of(frame) == Some(seq))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_record_and_a_state_change_landing_during_a_resume_replay_arrive_once() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    record_entry(&state, session_id, &transcript, user_text("one")).await;
    state.sessions.lock().await.insert(
        session_id.to_string(),
        entry_for(session_id, Arc::clone(&transcript)),
    );
    let mut wire = Wire::open(&state).await;

    let stall = state.stalls.replay.arm(session_id);
    wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
        "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
        .await;
    stall.reached().await;
    state.publish(Event::StateUpdate(
        uniji_protocol::prompt::StateUpdateNotification {
            session_id: session_id.to_string(),
            state: uniji_protocol::prompt::TurnState::Running,
            stop_reason: None,
            error: None,
        },
    ));
    record_entry(&state, session_id, &transcript, user_text("two")).await;
    stall.release();

    let frames = wire
        .read_settled("the resume reply", |frames| answers(frames, 2).is_some())
        .await;
    let mut whole: Vec<u64> = frames
        .iter()
        .filter(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["op"] == "add")
        .filter_map(|frame| frame["params"]["_meta"]["sh.uniji/entry"]["id"].as_u64())
        .collect();
    whole.sort_unstable();
    assert_eq!(
        whole,
        [1, 2],
        "each entry once, the replay's and the one landing in it"
    );
    let last_state = frames
        .iter()
        .rfind(|frame| frame["params"]["update"]["sessionUpdate"] == "state_update")
        .map(|frame| frame["params"]["update"]["state"].clone());
    assert_eq!(last_state, Some(json!("running")), "{frames:#?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_state_change_landing_during_a_resume_replay_follows_replay_complete() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    record_entry(&state, session_id, &transcript, user_text("one")).await;
    state.sessions.lock().await.insert(
        session_id.to_string(),
        entry_for(session_id, Arc::clone(&transcript)),
    );
    let mut wire = Wire::open(&state).await;

    let stall = state.stalls.replay.arm(session_id);
    wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
        "params": {"sessionId": session_id, "replayFrom": {"type": "start"}}}))
        .await;
    stall.reached().await;
    state.publish(Event::StateUpdate(
        uniji_protocol::prompt::StateUpdateNotification {
            session_id: session_id.to_string(),
            state: uniji_protocol::prompt::TurnState::Running,
            stop_reason: None,
            error: None,
        },
    ));
    stall.release();

    let frames = wire
        .read_settled("the resume reply", |frames| answers(frames, 2).is_some())
        .await;
    let tag = |frame: &Value| frame["params"]["update"]["sessionUpdate"].clone();
    let markers: Vec<usize> = (0..frames.len())
        .filter(|&at| tag(&frames[at]) == "replay_complete")
        .collect();
    let [marker] = markers[..] else {
        panic!("one replay_complete, not {markers:?}: {frames:#?}");
    };
    let running = frames
        .iter()
        .position(|frame| frame["params"]["update"]["state"] == "running")
        .expect("the live state change");
    assert!(
        marker < running,
        "the live state overtook the marker: {frames:#?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_notice_raised_while_a_replaying_resume_is_dispatched_follows_replay_complete() {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    record_entry(&state, session_id, &transcript, user_text("one")).await;
    let entry = entry_for(session_id, Arc::clone(&transcript));
    state
        .sessions
        .lock()
        .await
        .insert(session_id.to_string(), entry);
    let mut wire = Wire::open(&state).await;

    let stall = state.stalls.publish.arm(session_id);
    wire.send(json!({"jsonrpc": "2.0", "id": 2, "method": method::RESUME,
        "params": {"sessionId": session_id, "replayFrom": {"type": "start"},
            "configOptions": [{"configId": "mode", "type": "id", "value": "plan"}]}}))
        .await;
    stall.reached().await;
    state.publish(Event::SessionNotice(
        uniji_protocol::prompt::SessionNoticeNotification {
            session_id: session_id.to_string(),
            notice: v2::Notice::new(v2::NoticeSeverity::Warning, "raised mid-resume"),
        },
    ));
    stall.release();

    let frames = wire
        .read_settled("the resume reply", |frames| answers(frames, 2).is_some())
        .await;
    let at = |tag: &str| {
        frames
            .iter()
            .position(|frame| frame["params"]["update"]["sessionUpdate"] == tag)
            .unwrap_or_else(|| panic!("no {tag}: {frames:#?}"))
    };
    assert!(
        at("replay_complete") < at("notice"),
        "the notice overtook the marker: {frames:#?}"
    );
}

/// `docs/protocol/session-state.md` § Turn state in a list
#[tokio::test]
async fn a_connection_hears_a_turn_of_a_session_not_active_on_it_from_its_row() {
    let state = test_state();
    let mut turning = session_list_event();
    if let Event::SessionChanged(changed) = &mut turning {
        changed.session.uniji.state = Some(SessionState::Running);
    }
    let mut narrowed = Wire::open(&state).await;
    narrowed
        .send(
            json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
            "params": {"topic": "sessions"}}),
        )
        .await;
    narrowed
        .read_until("the reply", |frames| answers(frames, 2).is_some())
        .await;
    let mut whole = Wire::open(&state).await;

    state.publish(turning);
    state.publish(session_event_on_the_list(1));

    let ended = |frames: &[Value]| {
        frames
            .iter()
            .any(|frame| frame["method"] == notification::SESSION_DELETED)
    };
    let told = |frames: &[Value]| -> Vec<String> {
        frames
            .iter()
            .filter_map(|frame| {
                let update = &frame["params"]["update"];
                let row = &frame["params"]["session"]["_meta"]["sh.uniji/session"];
                match update["sessionUpdate"].as_str() {
                    Some("state_update") => Some(format!("state {}", update["state"])),
                    _ if row.is_object() => Some(format!("row {:?}", row.get("state"))),
                    _ => None,
                }
            })
            .collect()
    };
    let heard = narrowed.read_settled("the last event", ended).await;
    let row = r#"row Some(String("running"))"#;
    assert_eq!(told(&heard), [row]);
    let heard = whole.read_settled("the last event", ended).await;
    assert_eq!(told(&heard), [row]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_sessions_publish_in_flight_is_not_marked_as_seen() {
    for _ in 0..8 {
        let state = test_state();
        let mut wire = Wire::open(&state).await;
        let publisher = {
            let state = Arc::clone(&state);
            std::thread::spawn(move || {
                for n in 0..20 {
                    state.publish(session_event_on_the_list(n));
                }
            })
        };
        wire.send(
            json!({"jsonrpc": "2.0", "id": 2, "method": method::SUBSCRIBE,
            "params": {"topic": "sessions"}}),
        )
        .await;
        publisher.join().expect("publishes");
        let frames = wire
            .read_settled("the reply, then every event up to seq 20", |frames| {
                answers(frames, 2).is_some_and(|reply| {
                    frames[reply]["result"]["seq"] == 20 || answered_then_seq(frames, 2, 20)
                })
            })
            .await;
        let reply = answers(&frames, 2).expect("answered");
        let mark = frames[reply]["result"]["seq"].as_u64().expect("a seq");
        let after: Vec<u64> = frames[reply + 1..]
            .iter()
            .filter_map(|frame| frame["params"]["_meta"]["sh.uniji/seq"]["seq"].as_u64())
            .collect();
        let expected: Vec<u64> = (mark + 1..=20).collect();
        assert_eq!(
            after, expected,
            "every sessions event above the mark arrives"
        );
    }
}

async fn a_wire_on_one_recorded_session() -> (Arc<SharedState>, Wire, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("a temp dir");
    let (state, _events) = harness_at(dir.path().to_path_buf(), stub_adapter());
    let session_id = "stub:1:s";
    let transcript = Arc::new(Transcript::held(Vec::new()));
    record_entry(&state, session_id, &transcript, user_text("one")).await;
    state.sessions.lock().await.insert(
        session_id.to_string(),
        entry_for(session_id, Arc::clone(&transcript)),
    );
    let wire = Wire::open(&state).await;
    (state, wire, dir)
}

#[tokio::test]
async fn a_subscribe_in_a_batch_is_refused() {
    let (_state, mut wire, _dir) = a_wire_on_one_recorded_session().await;

    wire.send(json!([
        {"jsonrpc": "2.0", "id": 3, "method": method::SUBSCRIBE,
         "params": {"topic": "session:stub:1:s"}},
    ]))
    .await;
    let frames = wire.expect_frames(1).await;

    assert_eq!(frames.len(), 1, "nothing follows the refusal: {frames:?}");
    assert_eq!(frames[0]["id"], Value::Null);
    assert_eq!(frames[0]["error"]["code"], error_code::INVALID_REQUEST);
}
