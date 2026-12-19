//! The Uniji protocol over a pair of channels, for a client in the same process.

use std::sync::Arc;
use std::time::Duration;

use uniji_server::pipe::{Delivery, Ends, Pipe};
use uniji_server::serve;

use crate::hub::Hub;
use crate::upstream::Pushes;

/// Serves `hub` to one client over channels, pumping Paseo's pushes into it
/// for as long as the client holds the pipe. The client is served while the
/// hub reads its agents, and a failed read ends the pipe as a lost Paseo does.
pub(crate) fn serve_hub(hub: Arc<Hub>, pushes: Pushes) -> Pipe {
    let (mut pipe, ends) = Pipe::new();
    let Ends {
        lines,
        sink,
        closing,
        stop,
    } = ends;
    let pump = tokio::spawn(Arc::clone(&hub).pump(pushes));
    let accounts = tokio::spawn(Arc::clone(&hub).read_accounts());
    let listing = {
        let hub = Arc::clone(&hub);
        tokio::spawn(async move { hub.read_agents().await })
    };
    let session = tokio::spawn(serve::session(lines, sink, hub));
    let (pumping, reading, listing_handle, serving) = (
        pump.abort_handle(),
        accounts.abort_handle(),
        listing.abort_handle(),
        session.abort_handle(),
    );
    let supervisor = tokio::spawn(async move {
        let (mut pump, mut session, mut listing) = (pump, session, listing);
        let paseo_went = tokio::select! {
            pumped = &mut pump => Some(match pumped {
                Ok(Ok(())) => None,
                Ok(Err(error)) => Some(format!("{error:#}")),
                Err(error) => Some(error.to_string()),
            }),
            Ok(Err(reason)) = &mut listing => Some(Some(reason)),
            _ = &mut session => None,
        };
        accounts.abort();
        listing.abort();
        pump.abort();
        stop.send_replace(true);
        let reason = match paseo_went {
            Some(reason) => {
                // The session sees the stop only between lines, not while a full
                // request queue holds it behind a slow request.
                if tokio::time::timeout(SESSION_GRACE, &mut session)
                    .await
                    .is_err()
                {
                    session.abort();
                }
                reason
            }
            None => None,
        };
        let _ = closing.send(Delivery::Closed(reason)).await;
    });
    for task in [
        pumping,
        reading,
        listing_handle,
        serving,
        supervisor.abort_handle(),
    ] {
        pipe.abort_on_drop(task);
    }
    pipe
}

/// How long a stopped session may take to write what it already answered.
const SESSION_GRACE: Duration = Duration::from_millis(500);

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use insta::assert_json_snapshot;
    use serde_json::{Value, json};
    use tokio::sync::mpsc;
    use uniji_protocol::envelope::{Envelope, RequestId};
    use uniji_protocol::method;

    use super::*;
    use crate::fixtures::{initialize_params, paseo_listing_one_agent};
    use crate::hub::{Host, Hub};
    use crate::kept::Kept;
    use crate::snapshot;
    use crate::upstream::{ServerInfo, fake, fake_delaying};

    async fn piped() -> (Pipe, mpsc::UnboundedSender<Value>, Arc<Hub>) {
        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started");
        let (push, pushes) = mpsc::unbounded_channel();
        (serve_hub(Arc::clone(&hub), pushes), push, hub)
    }

    async fn ask(pipe: &mut Pipe, id: i64, method: &str, params: Value) -> Value {
        let request = Envelope::request(RequestId::Number(id), method, params);
        pipe.send(serde_json::to_string(&request).expect("encodes"))
            .expect("open");
        loop {
            let delivery = tokio::time::timeout(Duration::from_secs(5), pipe.next())
                .await
                .expect("answered in time");
            let Delivery::Frame(frame) = delivery else {
                panic!("closed before answering: {delivery:?}");
            };
            let reply: Value = serde_json::from_str(&frame).expect("json");
            if reply["id"] == json!(id) {
                return reply;
            }
        }
    }

    #[tokio::test]
    async fn a_pipe_client_is_greeted_and_lists_the_agent() {
        let (mut pipe, _push, _hub) = piped().await;
        let greeted = ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        assert!(greeted["result"].is_object(), "{greeted}");

        let listed = ask(&mut pipe, 2, method::LIST_SESSIONS, json!({})).await;
        let sessions = listed["result"]["sessions"].as_array().expect("sessions");
        assert_eq!(sessions.len(), 1, "{listed}");
        assert_eq!(sessions[0]["sessionId"], "a1", "{listed}");
    }

    #[tokio::test]
    async fn a_pipe_closes_with_a_reason_when_paseo_goes() {
        let (mut pipe, push, _hub) = piped().await;
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        drop(push);
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Delivery::Closed(reason) = pipe.next().await {
                    return reason;
                }
            }
        })
        .await
        .expect("closed in time");
        let reason = closed.expect("a reason");
        assert!(reason.contains("paseo connection closed"), "{reason}");
    }

    async fn greeting_from(info: ServerInfo) -> Value {
        let (upstream, _) = fake(paseo_listing_one_agent);
        let hub = Hub::start_hosted(upstream, info, Host::default(), Kept::default())
            .await
            .expect("started");
        let (_push, pushes) = mpsc::unbounded_channel();
        let mut pipe = serve_hub(hub, pushes);
        let greeted = ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        greeted["result"]["capabilities"].clone()
    }

    #[tokio::test]
    async fn a_pipe_advertises_what_paseo_said_it_is() {
        let capabilities = greeting_from(ServerInfo {
            version: Some("0.11.2".into()),
            hostname: Some("host".into()),
            ..ServerInfo::default()
        })
        .await;
        let _snapshots = snapshot::settings().bind_to_scope();
        assert_json_snapshot!(capabilities["_meta"][uniji_protocol::meta::key::UPSTREAM]);
    }

    #[tokio::test]
    async fn a_pipe_with_a_silent_paseo_advertises_no_upstream() {
        let capabilities = greeting_from(ServerInfo::default()).await;
        assert!(capabilities.is_object(), "{capabilities}");
        assert!(
            capabilities["_meta"]
                .get(uniji_protocol::meta::key::UPSTREAM)
                .is_none(),
            "{capabilities}"
        );
    }

    #[tokio::test]
    async fn a_pipe_advertises_no_home_when_paseo_suggests_nothing_under_it() {
        let (mut pipe, _push, _hub) = piped().await;
        let greeted = ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        let capabilities = &greeted["result"]["capabilities"];
        assert!(capabilities.is_object(), "{greeted}");
        assert!(
            capabilities["_meta"]
                .get(uniji_protocol::meta::key::HOME)
                .is_none(),
            "{greeted}"
        );
        assert!(
            capabilities["_meta"]
                .get(uniji_protocol::meta::key::DEFAULT_CWD)
                .is_none(),
            "{greeted}"
        );
    }

    #[tokio::test]
    async fn a_session_with_no_cwd_is_refused_rather_than_run_in_the_apps_directory() {
        let (upstream, requested) = fake(paseo_listing_one_agent);
        let hub = Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started");
        let (_push, pushes) = mpsc::unbounded_channel();
        let mut pipe = serve_hub(hub, pushes);
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        let refused = ask(&mut pipe, 2, method::NEW_SESSION, json!({})).await;
        assert_eq!(
            refused["error"]["code"],
            json!(uniji_protocol::envelope::error_code::INVALID_PARAMS),
            "{refused}"
        );
        assert!(
            refused["error"]["message"]
                .as_str()
                .is_some_and(|message| message.contains("cwd")),
            "{refused}"
        );
        let requested = requested.lock().expect("unpoisoned").clone();
        assert!(
            !requested.iter().any(|kind| kind == "create_agent_request"),
            "{requested:?}"
        );
    }

    const PASEO_HOME: &str = "/Users/demo/ada";

    /// A Paseo whose home holds `Code`, recording each request it is sent.
    fn paseo_at_home(
        sent: &Arc<std::sync::Mutex<Vec<Value>>>,
    ) -> impl Fn(&Value) -> Vec<Value> + Send + 'static {
        let sent = Arc::clone(sent);
        move |request| {
            sent.lock().expect("unpoisoned").push(request.clone());
            match request["type"].as_str().unwrap_or_default() {
                "directory_suggestions_request" => {
                    vec![
                        json!({"type": "directory_suggestions_response", "payload": {
                            "directories": ["/Users/demo/ada/Code"],
                            "entries": [{"path": "/Users/demo/ada/Code", "kind": "directory"}],
                            "error": null,
                        }}),
                    ]
                }
                "get_providers_snapshot_request" => vec![json!({"type": "reply", "payload": {
                    "entries": [{"provider": "claude", "status": "ready"}],
                }})],
                "create_agent_request" => vec![json!({"type": "reply", "payload": {"agent": {
                    "id": "n1", "provider": "claude", "cwd": PASEO_HOME, "status": "idle",
                    "createdAt": "2026-10-21T08:00:00Z", "updatedAt": "2026-10-21T08:00:00Z",
                }}})],
                _ => paseo_listing_one_agent(request),
            }
        }
    }

    struct AtHome {
        pipe: Pipe,
        _push: mpsc::UnboundedSender<Value>,
        greeted: Value,
        sent: Arc<std::sync::Mutex<Vec<Value>>>,
    }

    async fn piped_at_home() -> AtHome {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (upstream, _) = fake(paseo_at_home(&sent));
        let hub = Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started");
        let (push, pushes) = mpsc::unbounded_channel();
        let mut pipe = serve_hub(hub, pushes);
        let greeted = ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        AtHome {
            pipe,
            _push: push,
            greeted,
            sent,
        }
    }

    fn sent_of(sent: &Arc<std::sync::Mutex<Vec<Value>>>, kind: &str) -> Vec<Value> {
        sent.lock()
            .expect("unpoisoned")
            .iter()
            .filter(|request| request["type"] == kind)
            .cloned()
            .collect()
    }

    #[tokio::test]
    async fn a_pipe_advertises_the_home_paseo_suggests_paths_under() {
        let AtHome { greeted, sent, .. } = piped_at_home().await;

        assert_eq!(
            greeted["result"]["capabilities"]["_meta"][uniji_protocol::meta::key::HOME],
            json!(PASEO_HOME),
            "{greeted}"
        );
        let asked = sent_of(&sent, "directory_suggestions_request");
        assert_eq!(asked.len(), 1, "{asked:?}");
        assert_eq!(asked[0]["query"], "~/", "{asked:?}");
        assert!(asked[0].get("cwd").is_none(), "{asked:?}");
    }

    #[tokio::test]
    async fn a_session_with_no_cwd_runs_in_paseos_home() {
        let mut home = piped_at_home().await;

        let created = ask(&mut home.pipe, 2, method::NEW_SESSION, json!({})).await;

        assert!(created["result"].is_object(), "{created}");
        let create = sent_of(&home.sent, "create_agent_request");
        assert_eq!(create.len(), 1, "{create:?}");
        assert_eq!(create[0]["config"]["cwd"], PASEO_HOME, "{create:?}");
    }

    #[tokio::test]
    async fn a_pipe_advertises_the_directory_a_cwdless_session_runs_in() {
        let AtHome { greeted, .. } = piped_at_home().await;

        assert_eq!(
            greeted["result"]["capabilities"]["_meta"][uniji_protocol::meta::key::DEFAULT_CWD],
            json!(PASEO_HOME),
            "{greeted}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_paseo_that_never_suggests_opens_in_time_with_no_home() {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (upstream, _) = fake_delaying(
            Some(("directory_suggestions_request", Duration::from_secs(600))),
            paseo_at_home(&sent),
        );
        let opening = Hub::open_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
            Arc::default(),
        );

        // Under the fake upstream's own 5s request timeout, which would otherwise end the wait.
        let hub = tokio::time::timeout(Duration::from_secs(4), opening)
            .await
            .expect("opened before the embedded open's deadline");

        assert_eq!(hub.home(), None);
    }

    const SLOW_LISTING: Duration = Duration::from_millis(500);

    async fn opened_while_listing_slowly(
        answer: impl Fn(&Value) -> Vec<Value> + Send + 'static,
    ) -> (Pipe, mpsc::UnboundedSender<Value>) {
        let (upstream, _) = fake_delaying(Some(("fetch_agents_request", SLOW_LISTING)), answer);
        let hub = Hub::open_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
            Arc::default(),
        )
        .await;
        let (push, pushes) = mpsc::unbounded_channel();
        (serve_hub(hub, pushes), push)
    }

    async fn pushed(pipe: &mut Pipe, method: &str) -> Value {
        loop {
            let delivery = tokio::time::timeout(Duration::from_secs(5), pipe.next())
                .await
                .expect("pushed in time");
            let Delivery::Frame(frame) = delivery else {
                panic!("closed before {method}: {delivery:?}");
            };
            let frame: Value = serde_json::from_str(&frame).expect("json");
            if frame["method"] == method {
                return frame;
            }
        }
    }

    #[tokio::test]
    async fn initialize_is_answered_before_a_slow_agent_list_and_the_list_fills_after() {
        let (mut pipe, _push) = opened_while_listing_slowly(paseo_listing_one_agent).await;
        let started = tokio::time::Instant::now();
        let greeted = ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        assert!(greeted["result"].is_object(), "{greeted}");
        assert!(started.elapsed() < SLOW_LISTING, "{:?}", started.elapsed());

        let listed = ask(&mut pipe, 2, method::LIST_SESSIONS, json!({})).await;
        assert_eq!(listed["result"]["sessions"], json!([]), "{listed}");
        assert_eq!(
            listed["result"]["_meta"]["sh.uniji/sessionList"]["partial"],
            json!(true),
            "{listed}"
        );

        let changed = pushed(&mut pipe, uniji_protocol::notification::SESSION_CHANGED).await;
        assert_eq!(changed["params"]["session"]["sessionId"], "a1", "{changed}");
        let listed = ask(&mut pipe, 3, method::LIST_SESSIONS, json!({})).await;
        assert_eq!(
            listed["result"]["sessions"][0]["sessionId"], "a1",
            "{listed}"
        );
    }

    #[tokio::test]
    async fn a_reread_mid_read_waits_for_that_read_and_reads_no_more() {
        let reads = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&reads);
        let (mut pipe, _push) = opened_while_listing_slowly(move |request| {
            if request["type"] == "fetch_agents_request" {
                counted.fetch_add(1, Ordering::SeqCst);
            }
            paseo_listing_one_agent(request)
        })
        .await;
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;

        let whole = ask(
            &mut pipe,
            2,
            method::LIST_SESSIONS,
            json!({"_meta": {"sh.uniji/sessionList": {"reread": true}}}),
        )
        .await;
        assert_eq!(whole["result"]["sessions"][0]["sessionId"], "a1", "{whole}");
        assert!(
            whole["result"]["_meta"]["sh.uniji/sessionList"]
                .get("partial")
                .is_none(),
            "{whole}"
        );
        assert_eq!(reads.load(Ordering::SeqCst), 1);

        let listed = ask(&mut pipe, 3, method::LIST_SESSIONS, json!({})).await;
        assert!(
            listed["result"]["_meta"]["sh.uniji/sessionList"]
                .get("partial")
                .is_none(),
            "{listed}"
        );
    }

    #[tokio::test]
    async fn a_session_not_yet_listed_is_waited_for_rather_than_refused() {
        let (mut pipe, _push) = opened_while_listing_slowly(paseo_listing_one_agent).await;
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        let renamed = ask(
            &mut pipe,
            2,
            method::SET_TITLE,
            json!({"sessionId": "a1", "title": "kept"}),
        )
        .await;
        assert!(renamed["result"].is_object(), "{renamed}");

        let refused = ask(
            &mut pipe,
            3,
            method::SET_TITLE,
            json!({"sessionId": "nowhere", "title": "kept"}),
        )
        .await;
        assert_eq!(
            refused["error"],
            json!(uniji_protocol::envelope::RpcError::unknown_session(
                "nowhere"
            )),
            "{refused}"
        );
    }

    #[tokio::test]
    async fn a_failed_agent_read_closes_the_pipe_with_its_reason() {
        let (mut pipe, _push) =
            opened_while_listing_slowly(|request| match request["type"].as_str() {
                Some("fetch_agents_request") => {
                    vec![json!({"type": "rpc_error", "payload": {"error": "no agents today"}})]
                }
                _ => paseo_listing_one_agent(request),
            })
            .await;
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        let closed = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Delivery::Closed(reason) = pipe.next().await {
                    return reason;
                }
            }
        })
        .await
        .expect("closed in time");
        let reason = closed.expect("a reason");
        assert!(reason.contains("reading Paseo's agents"), "{reason}");
        assert!(reason.contains("no agents today"), "{reason}");
    }

    /// A pipe whose request queue is full behind a rename Paseo holds until the
    /// fake's own 5s timeout.
    async fn queued_behind_a_slow_rename() -> (Pipe, mpsc::UnboundedSender<Value>, Arc<Hub>) {
        let (upstream, _) = fake_delaying(
            Some(("update_agent_request", Duration::from_secs(600))),
            paseo_listing_one_agent,
        );
        let hub = Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started");
        let (push, pushes) = mpsc::unbounded_channel();
        let mut pipe = serve_hub(Arc::clone(&hub), pushes);
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        for id in 2..40 {
            let rename = Envelope::request(
                RequestId::Number(id),
                method::SET_TITLE,
                json!({"sessionId": "a1", "title": "slow"}),
            );
            pipe.send(serde_json::to_string(&rename).expect("encodes"))
                .expect("open");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        (pipe, push, hub)
    }

    #[tokio::test]
    async fn paseo_going_closes_a_pipe_with_a_full_request_queue_in_time() {
        let (mut pipe, push, _hub) = queued_behind_a_slow_rename().await;
        drop(push);
        let closed = tokio::time::timeout(Duration::from_secs(1), async {
            loop {
                if let Delivery::Closed(reason) = pipe.next().await {
                    return reason;
                }
            }
        })
        .await
        .expect("closed within a second");
        assert!(closed.is_some_and(|reason| reason.contains("paseo connection closed")));
    }

    #[tokio::test]
    async fn dropping_a_pipe_with_a_full_request_queue_releases_the_hub() {
        let (pipe, _push, hub) = queued_behind_a_slow_rename().await;
        let weak = Arc::downgrade(&hub);
        drop(hub);
        drop(pipe);
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak.strong_count() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the hub outlived its pipe");
    }

    fn paseo_listing_two_agents(
        sent: &Arc<std::sync::Mutex<Vec<Value>>>,
    ) -> impl Fn(&Value) -> Vec<Value> + Send + 'static {
        let sent = Arc::clone(sent);
        move |request| {
            sent.lock().expect("unpoisoned").push(request.clone());
            let mut replies = paseo_listing_one_agent(request);
            if request["type"] == "fetch_agents_request" {
                let mut second = replies[0]["payload"]["entries"][0].clone();
                second["agent"]["id"] = json!("a2");
                replies[0]["payload"]["entries"]
                    .as_array_mut()
                    .expect("a list")
                    .push(second);
            }
            replies
        }
    }

    /// One busy minute of one agent's stream, at the rate and mix
    fn a_busy_minute(agent: &str) -> Vec<Value> {
        const ROUNDS: u64 = 62;
        const CHUNKS_PER_ROUND: u64 = 6;
        let at = |seq: u64, event: Value| {
            json!({"type": "agent_stream", "payload": {
                "agentId": agent, "timestamp": "2026-11-05T09:00:00Z", "seq": seq, "event": event,
            }})
        };
        let item = |item: Value| json!({"type": "timeline", "turnId": "t1", "item": item});
        let mut seq = 0;
        let mut next = |event: Value| {
            seq += 1;
            at(seq, event)
        };
        let mut events = vec![next(item(json!({"type": "user_message", "text": "go"})))];
        for round in 0..ROUNDS {
            for _ in 0..CHUNKS_PER_ROUND {
                events.push(next(item(
                    json!({"type": "assistant_message", "text": "x".repeat(24)}),
                )));
            }
            let call = |status: &str| {
                json!({"type": "tool_call", "callId": format!("c{round}"), "name": "Bash",
                    "detail": {"type": "shell", "command": "echo one"},
                    "status": status, "error": null})
            };
            events.push(next(item(call("running"))));
            events.push(next(item(call("completed"))));
        }
        events.push(next(json!({"type": "turn_completed"})));
        events
    }

    async fn frames_until_quiet(pipe: &mut Pipe) -> Vec<String> {
        let mut frames = Vec::new();
        while let Ok(Delivery::Frame(frame)) =
            tokio::time::timeout(Duration::from_millis(500), pipe.next()).await
        {
            frames.push(frame);
        }
        frames
    }

    fn belonging_to(frames: &[String], session: &str) -> Vec<String> {
        frames
            .iter()
            .filter(|frame| {
                let frame: Value = serde_json::from_str(frame).expect("json");
                frame["params"]["sessionId"] == session
            })
            .cloned()
            .collect()
    }

    fn timeline_subscription(sent: &std::sync::Mutex<Vec<Value>>) -> Vec<String> {
        let sent = sent.lock().expect("unpoisoned");
        let request = sent
            .iter()
            .rfind(|request| request["type"] == "agent.timeline.set_subscription.request")
            .expect("subscribed");
        let mut agents: Vec<String> =
            serde_json::from_value(request["agentIds"].clone()).expect("a list of agent ids");
        agents.sort();
        agents
    }

    async fn piped_with_two_agents() -> (
        Pipe,
        mpsc::UnboundedSender<Value>,
        Arc<std::sync::Mutex<Vec<Value>>>,
    ) {
        let sent = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (upstream, _) = fake(paseo_listing_two_agents(&sent));
        let hub = Hub::start_hosted(
            upstream,
            ServerInfo::default(),
            Host::default(),
            Kept::default(),
        )
        .await
        .expect("started");
        let (push, pushes) = mpsc::unbounded_channel();
        let mut pipe = serve_hub(hub, pushes);
        ask(&mut pipe, 1, method::INITIALIZE, initialize_params()).await;
        (pipe, push, sent)
    }

    #[tokio::test]
    async fn a_session_the_client_left_keeps_streaming_over_the_pipe() {
        let (mut pipe, push, sent) = piped_with_two_agents().await;
        for (id, session) in [(2, "a1"), (3, "a2")] {
            let opened = ask(
                &mut pipe,
                id,
                method::OPEN_SESSION,
                json!({"sessionId": session}),
            )
            .await;
            assert!(opened.get("error").is_none(), "{opened}");
            let resumed = ask(
                &mut pipe,
                id + 10,
                method::RESUME,
                json!({"sessionId": session}),
            )
            .await;
            assert!(resumed.get("error").is_none(), "{resumed}");
        }
        frames_until_quiet(&mut pipe).await;

        let minute = a_busy_minute("a1");
        let upstream_bytes: usize = minute.iter().map(|event| event.to_string().len()).sum();
        let upstream_frames = minute.len();
        let reader = tokio::spawn(async move { frames_until_quiet(&mut pipe).await });
        for event in minute {
            push.send(event).expect("pump alive");
        }
        let frames = reader.await.expect("read");

        let left = belonging_to(&frames, "a1");
        let client_bytes: usize = left.iter().map(String::len).sum();
        println!(
            "left session, one busy minute: upstream {upstream_frames} frames, \
             {upstream_bytes} bytes; client {} frames, {client_bytes} bytes",
            left.len(),
        );
        assert!(!left.is_empty(), "a left session stopped streaming");
        assert_eq!(timeline_subscription(&sent), ["a1", "a2"]);
        assert!(
            sent.lock()
                .expect("unpoisoned")
                .iter()
                .all(|request| request["type"] != "archive_agent_request"),
            "leaving a session archived it",
        );
    }

    #[tokio::test]
    async fn close_cancels_without_archiving_upstream_and_archive_files() {
        let (mut pipe, _push, sent) = piped_with_two_agents().await;
        let archive_requests = |sent: &Arc<std::sync::Mutex<Vec<Value>>>| {
            sent.lock()
                .expect("unpoisoned")
                .iter()
                .filter(|request| request["type"] == "archive_agent_request")
                .count()
        };

        let closed = ask(&mut pipe, 2, method::CLOSE, json!({"sessionId": "a1"})).await;
        assert_eq!(closed["result"], json!({}), "{closed}");
        assert_eq!(archive_requests(&sent), 0, "a close files nothing upstream");

        for verb in [method::CLOSE, method::DELETE] {
            let absent = ask(&mut pipe, 4, verb, json!({"sessionId": "nowhere"})).await;
            assert_eq!(absent["result"], json!({}), "{verb}: {absent}");
        }

        let archived = ask(&mut pipe, 3, method::ARCHIVE, json!({"sessionId": "a1"})).await;
        assert_eq!(archived["result"], json!({}), "{archived}");
        assert_eq!(archive_requests(&sent), 1);
    }

    #[tokio::test]
    async fn a_session_never_opened_sends_the_client_nothing() {
        let (mut pipe, push, sent) = piped_with_two_agents().await;
        ask(
            &mut pipe,
            2,
            method::OPEN_SESSION,
            json!({"sessionId": "a1"}),
        )
        .await;
        frames_until_quiet(&mut pipe).await;

        for event in a_busy_minute("a2") {
            push.send(event).expect("pump alive");
        }
        let frames = frames_until_quiet(&mut pipe).await;

        assert_eq!(belonging_to(&frames, "a2"), Vec::<String>::new());
        assert_eq!(timeline_subscription(&sent), ["a1"]);
    }

    #[tokio::test]
    async fn dropping_a_pipe_leaves_no_task_behind() {
        let (pipe, _push, hub) = piped().await;
        let weak = Arc::downgrade(&hub);
        drop(hub);
        drop(pipe);
        tokio::time::timeout(Duration::from_secs(1), async {
            while weak.strong_count() > 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the hub outlived its pipe");
    }
}
