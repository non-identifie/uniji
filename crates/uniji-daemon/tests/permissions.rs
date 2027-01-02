//! The permission frame, driven end to end against an in-process ACP adapter.
//!
//! The adapter here is a real ACP agent that asks permission before it will
//! answer a prompt, so the responder the daemon holds is a real one and the
//! turn behind it is really blocked. No `npx`, no socket, no subprocess.
//!
//! What every test below is ultimately pinning is one sentence: **the daemon
//! never chooses a permission answer.** That is a negative, and the only honest
//! way to assert it is to raise a request, refuse to answer, and show that
//! nothing moved.

use std::sync::Arc;
use std::time::Duration;

use crate::calls::{new_session, prompt};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf};
use tokio::sync::broadcast;
use uniji_daemon::asks::{AskScope, Lease, Recorded};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::permission::{Permission, RequestedPermission};
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::session_file::record_entry;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    PROPOSED_CALL_ID, PermissionLog, StubProposal, asking_stub_runner, harness, harness_at,
    writing_main,
};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::entry::{EntryBody, PermissionBody, v2};
use uniji_protocol::{
    RpcError, error_code,
    event::Event,
    initialize::{Implementation, InitializeRequest, InitializeRequestExt},
    method, notification,
    permission::{PermissionRequestedNotification, RespondPermissionRequest},
    prompt::TurnState,
    request::ClientRequest,
    session::{OpenSessionRequest, OpenSessionResponse, SessionState},
};

fn wire(value: &impl serde::Serialize) -> Value {
    serde_json::to_value(value).expect("serialises")
}

fn called(permission: &PermissionBody) -> Value {
    wire(permission)["subject"]["toolCall"].clone()
}

/// How long a test waits for something that should happen.
const SOON: Duration = Duration::from_secs(5);

/// How long it waits to conclude something did *not* happen.
///
/// A negative needs a bound, and this is it. Generous enough that a daemon
/// which *did* select an option — the behaviour this frame deleted — would have
/// answered many times over inside it: the old responder picked off a `Vec` in
/// the same task that received the request.
const NEVER: Duration = Duration::from_millis(300);

/// A daemon whose one adapter asks permission on every prompt.
fn asking_daemon() -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    PermissionLog,
) {
    asking_daemon_proposing(StubProposal::default())
}

/// The same daemon, with an adapter that says what its call means to do.
///
/// Split from [`asking_daemon`] rather than replacing it: the terse request is
/// the case ACP obliges an adapter to send and nothing more, and it stays under
/// test on its own so widening what a request *may* carry cannot quietly become
/// something the fold requires.
fn asking_daemon_proposing(
    proposal: StubProposal,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    PermissionLog,
) {
    let asked = PermissionLog::new();
    let (state, events) = harness(vec![(
        "claude".to_string(),
        asking_stub_runner("acp", asked.clone(), proposal),
    )]);
    (state, events, asked)
}

/// The same daemon, persisting to a real directory — for the tests that assert
/// what a restart gives back rather than what a live client is shown.
fn asking_daemon_at(
    sessions_dir: std::path::PathBuf,
    proposal: StubProposal,
) -> (
    Arc<SharedState>,
    broadcast::Receiver<SequencedEvent>,
    PermissionLog,
) {
    let asked = PermissionLog::new();
    let (state, events) = harness_at(
        sessions_dir,
        vec![(
            "claude".to_string(),
            asking_stub_runner("acp", asked.clone(), proposal),
        )],
    );
    (state, events, asked)
}

async fn answer(
    state: &Arc<SharedState>,
    permission_id: &str,
    option_id: &str,
) -> Result<serde_json::Value, RpcError> {
    respond(
        state,
        permission_id,
        v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new(option_id)),
    )
    .await
}

async fn respond(
    state: &Arc<SharedState>,
    permission_id: &str,
    outcome: v2::RequestPermissionOutcome,
) -> Result<serde_json::Value, RpcError> {
    handle_request(
        ClientRequest::RespondPermission(RespondPermissionRequest {
            permission_id: permission_id.to_string(),
            outcome,
        }),
        state,
    )
    .await
}

fn requested_call(request: &PermissionRequestedNotification) -> Value {
    wire(request)["subject"]["toolCall"].clone()
}

/// Reads the stream until the permission request the agent raised.
async fn next_request(
    events: &mut broadcast::Receiver<SequencedEvent>,
) -> PermissionRequestedNotification {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionRequested(params),
                ..
            }) = events.recv().await
            {
                return params;
            }
        }
    })
    .await
    .expect("the agent's request must reach every promoted connection")
}

/// Reads the stream until this session's turn ends, returning its stop reason.
async fn turn_ends(events: &mut broadcast::Receiver<SequencedEvent>, session_id: &str) -> Value {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::StateUpdate(params),
                ..
            }) = events.recv().await
                && params.session_id == session_id
                && let Some(stop_reason) = &params.stop_reason
            {
                return wire(stop_reason);
            }
        }
    })
    .await
    .expect("the turn must end once the agent has its answer")
}

/// **The invariant, as a test.** A request is raised, nobody answers, and the
/// daemon selects nothing — so the agent is told nothing and its turn stays
/// blocked. Then one client answers, and exactly that answer reaches the agent.
///
/// Written as one test on purpose: "the daemon chose nothing" is only
/// meaningful next to "and a client's choice did get through", or a daemon that
/// had simply broken the responder would pass the first half.
#[tokio::test]
async fn nothing_in_the_daemon_answers_and_a_clients_answer_is_what_reaches_the_agent() {
    let (state, mut events, asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    assert_eq!(request.session_id, session_id);
    assert_eq!(request.title, "Write src/main.rs");
    assert_eq!(requested_call(&request)["kind"], "edit");
    assert_eq!(
        request
            .options
            .iter()
            .map(|option| option.option_id.to_string())
            .collect::<Vec<_>>(),
        ["allow", "always", "reject"],
        "the agent's own options, in the order it offered them"
    );

    // The part that used to be auto-approved. Nobody has answered, so nobody
    // may have told the agent anything.
    tokio::time::sleep(NEVER).await;
    assert!(
        asked.outcomes().is_empty(),
        "the daemon selected an option nobody chose: {:?}",
        asked.outcomes()
    );

    // ...and a client's answer is what unblocks it, unchanged.
    answer(&state, &request.permission_id, "reject")
        .await
        .expect("a client may answer");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(
        asked.selected(),
        ["reject"],
        "the agent is handed the option the client picked, not an allow-shaped one"
    );
}

/// A blocked turn reaches a Uniji client as `state_update`s and as rows stating the same states,
/// while `session/list` keeps the status as the fallback.
/// The protocol's session-state page § `session/changed`
#[tokio::test]
async fn a_blocked_turn_reaches_a_uniji_client_as_state_updates_and_rows() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let mut heard = Vec::new();
    prompt(&state, &session_id, "write the file").await;
    let request = tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the stream stays open").event;
            if let Event::PermissionRequested(params) = &event {
                let params = params.clone();
                heard.push(event);
                return params;
            }
            heard.push(event);
        }
    })
    .await
    .expect("the agent asks");

    let listed = tokio::time::timeout(SOON, async {
        loop {
            let result =
                handle_request(
                    ClientRequest::ListSessions(
                        uniji_protocol::session::ListSessionsRequest::default(),
                    ),
                    &state,
                )
                .await
                .expect("lists");
            let status = result["sessions"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|row| row["sessionId"] == session_id.as_str())
                .map(|row| row["_meta"]["sh.uniji/session"]["state"].clone());
            if status == Some(json!("requires_action")) {
                return status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await;
    assert!(listed.is_ok(), "session/list never read requires_action");

    answer(&state, &request.permission_id, "reject")
        .await
        .expect("a client may answer");
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the stream stays open").event;
            let ended = event
                .turn_end()
                .is_some_and(|ended| ended.session_id == session_id);
            heard.push(event);
            if ended {
                return;
            }
        }
    })
    .await
    .expect("the turn ends once answered");

    let states: Vec<_> = heard
        .iter()
        .filter_map(|event| match event {
            Event::StateUpdate(update) if update.session_id == session_id => Some(update.state),
            _ => None,
        })
        .collect();
    assert_eq!(
        states,
        [
            TurnState::Running,
            TurnState::RequiresAction,
            TurnState::Running,
            TurnState::Idle,
        ]
    );
    let rows: Vec<_> = heard
        .iter()
        .filter_map(|event| match event {
            Event::SessionChanged(changed) if changed.session.id == session_id => {
                Some(changed.session.status().clone())
            }
            _ => None,
        })
        .collect();
    let mut rows = rows;
    rows.dedup();
    assert_eq!(
        rows,
        [
            SessionState::Idle,
            SessionState::Running,
            SessionState::RequiresAction,
            SessionState::Running,
        ],
        "each pushed row up to the turn's end states the turn state"
    );
    assert!(
        heard.iter().all(|event| event.method() != "turn_end"),
        "no turn_end is sent"
    );
}

/// **The rung-5 trigger, discharged.** A permission answered today must still
/// be in the transcript tomorrow — so this asserts against a *restart*, not
/// against the live daemon's own memory. A client-side record would pass the
/// live half and fail here, which is the whole distinction the slice is about.
///
/// Exercised through `restore` rather than by re-reading the running daemon:
/// the entry has to survive the round trip through the file, since that file is
/// all a reopened session has.
#[tokio::test]
async fn an_answered_permission_is_in_the_transcript_a_restart_reads_back() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let (state, mut events, _asked) =
            asking_daemon_at(dir.path().to_path_buf(), StubProposal::default());
        let session_id = new_session(&state).await;
        prompt(&state, &session_id, "write the file").await;

        let request = next_request(&mut events).await;
        answer(&state, &request.permission_id, "allow")
            .await
            .expect("a client may answer");
        turn_ends(&mut events, &session_id).await;
        session_id
    };

    let restored = restore(dir.path()).await;
    let session = restored
        .sessions
        .get(&session_id)
        .expect("the session restores");
    let transcript = session.transcript.lock().await;
    let permissions: Vec<&PermissionBody> = transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Permission(body) => Some(body),
            _ => None,
        })
        .collect();

    assert_eq!(
        permissions.len(),
        1,
        "one entry per request, recorded once and updated in place — not one per state it passed through",
    );
    let recorded = permissions[0];
    assert_eq!(recorded.title, "Write src/main.rs");
    assert_eq!(called(recorded)["kind"], "edit");
    assert_eq!(
        wire(&recorded.outcome),
        json!({"outcome": "selected", "optionId": "allow"}),
        "the decision, not just the question",
    );
    assert!(
        wire(&recorded.options)
            .as_array()
            .expect("an array")
            .iter()
            .any(|option| option["optionId"] == "allow" && option["name"] == "Allow"),
        "the options come back too, so a reader is shown the label rather than the raw id",
    );
    assert!(
        recorded
            .decided_at
            .is_some_and(|at| at >= recorded.requested_at),
        "answered after it was asked",
    );
}

/// A request nobody answered is history too. The turn it blocked is over, so an
/// entry left pending would render as a decision still waiting — which is the
/// hole this slice closes, wearing a different hat.
#[tokio::test]
async fn a_withdrawn_permission_is_recorded_as_withdrawn() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;
    let request = next_request(&mut events).await;

    uniji_daemon::ipc::cancel_session(
        uniji_protocol::prompt::CancelSessionNotification::new(session_id.clone()),
        &state,
    )
    .await
    .expect("a running turn may be cancelled");

    let recorded = tokio::time::timeout(SOON, async {
        loop {
            let sessions = state.sessions.lock().await;
            let transcript = sessions
                .get(&session_id)
                .expect("the session is in the session list")
                .transcript
                .clone();
            drop(sessions);
            let held = transcript.lock().await;
            let found = held.iter().find_map(|entry| match &entry.body {
                EntryBody::Permission(body)
                    if body.permission_id == request.permission_id && body.outcome.is_some() =>
                {
                    Some(body.clone())
                }
                _ => None,
            });
            drop(held);
            if let Some(body) = found {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("a withdrawn request is resolved in the transcript, not left pending");

    assert_eq!(wire(&recorded.outcome), json!({"outcome": "cancelled"}));
}

/// The resolution is broadcast, not returned only to whoever answered: a
/// *different* client may have the request on screen, and needs to be told what
/// happened rather than left with a prompt that never resolves.
#[tokio::test]
async fn resolving_is_announced_to_every_connection_with_the_option_that_won() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    answer(&state, &request.permission_id, "allow")
        .await
        .expect("a client may answer");

    let resolved = tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionResolved(params),
                ..
            }) = events.recv().await
            {
                return params;
            }
        }
    })
    .await
    .expect("resolution is broadcast");

    assert_eq!(resolved.permission_id, request.permission_id);
    assert_eq!(resolved.session_id, session_id);
    assert_eq!(
        resolved.outcome,
        v2::RequestPermissionOutcome::Selected(v2::SelectedPermissionOutcome::new("allow")),
        "the outcome names the option, so another client can say what happened"
    );
}

/// A client that was not connected when the broadcast went out finds the
/// request by opening the session — the phone-reconnects case, and what makes
/// unbounded queueing recoverable rather than a way to lose a turn.
///
/// The events stream here is deliberately never read: it stands in for a client
/// that was not there.
#[tokio::test]
async fn a_client_attaching_after_the_broadcast_finds_the_request_on_open_session() {
    let (state, events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;
    drop(events);

    // Wait for the request to exist without having observed it being announced.
    let pending = tokio::time::timeout(SOON, async {
        loop {
            let pending = state.asks.permissions.pending_for(&session_id);
            if !pending.is_empty() {
                return pending;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("the agent raises a request");

    let opened: OpenSessionResponse = serde_json::from_value(
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.clone(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens"),
    )
    .expect("decodes");

    assert_eq!(
        opened.pending_permissions.len(),
        1,
        "a request raised before this client existed is still there to answer"
    );
    assert_eq!(
        opened.state,
        uniji_protocol::session::SessionState::RequiresAction
    );
    assert_eq!(
        opened.pending_permissions[0].permission_id,
        pending[0].permission_id
    );
    assert_eq!(
        opened.pending_permissions[0].options.len(),
        3,
        "carried in the same shape a live notification has, so one renderer covers both"
    );

    // And it is answerable off that, which is the whole point of carrying it.
    answer(
        &state,
        &opened.pending_permissions[0].permission_id,
        "allow",
    )
    .await
    .expect("a late client may answer");
}

/// A session that is not blocked carries nothing, so a client does not render a
/// prompt for somebody else's tool call.
#[tokio::test]
async fn opening_an_unblocked_session_carries_no_pending_permissions() {
    let (state, _events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;

    let opened: OpenSessionResponse = serde_json::from_value(
        handle_request(
            ClientRequest::OpenSession(OpenSessionRequest {
                session_id: session_id.clone(),
                limit: None,
            }),
            &state,
        )
        .await
        .expect("the session opens"),
    )
    .expect("decodes");

    assert_eq!(
        opened.pending_permissions,
        [] as [uniji_protocol::permission::PermissionRequestedNotification; 0]
    );
}

/// First answer wins; the loser is refused rather than silently dropped, and
/// gets the one code that covers both "never existed" and "someone beat you to
/// it" — a client cannot act differently on those.
#[tokio::test]
async fn a_second_answer_is_refused_with_the_same_code_as_an_unknown_one() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    answer(&state, &request.permission_id, "allow")
        .await
        .expect("the first answer lands");

    let refused = answer(&state, &request.permission_id, "reject")
        .await
        .expect_err("a resolved request must not be answerable twice");
    assert_eq!(refused.code, error_code::UNKNOWN_PERMISSION);

    let unknown = answer(&state, "perm-does-not-exist", "allow")
        .await
        .expect_err("a request nobody raised is not answerable");
    assert_eq!(
        unknown.code, refused.code,
        "one code for both: the correct handling is the same dismissal either way"
    );
}

/// A client connected the way one over a socket is.
struct Connected {
    lines: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
}

impl Connected {
    async fn to(state: &Arc<SharedState>) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (read, write) = tokio::io::split(server);
        tokio::spawn(uniji_daemon::ipc::serve_connection(
            ByteLines::new(read),
            ByteSink(write),
            state.clone(),
        ));
        let (read, write) = tokio::io::split(client);
        let mut connected = Self {
            lines: BufReader::new(read).lines(),
            write,
        };
        let initialize = wire(&InitializeRequest::uniji_client(Implementation::new(
            "uniji-test",
            "0.0.0",
        )));
        connected.request(1, method::INITIALIZE, &initialize).await;
        while connected.frame().await["id"] != 1 {}
        connected
    }

    async fn request(&mut self, id: i64, method: &str, params: &Value) {
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let line = format!("{frame}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    async fn frame(&mut self) -> Value {
        let line = tokio::time::timeout(SOON, self.lines.next_line())
            .await
            .expect("the daemon says something")
            .expect("reads")
            .expect("the daemon did not close");
        serde_json::from_str(&line).expect("json")
    }

    async fn resume(&mut self, id: i64, session_id: &str) {
        self.request(id, method::RESUME, &json!({ "sessionId": session_id }))
            .await;
        loop {
            let frame = self.frame().await;
            if frame["id"] == id && frame.get("method").is_none() {
                assert!(frame.get("result").is_some(), "{frame}");
                return;
            }
        }
    }

    /// The next request the daemon sends this client.
    async fn asked(&mut self) -> Value {
        loop {
            let frame = self.frame().await;
            if frame.get("method").is_some() && frame.get("id").is_some() {
                return frame;
            }
        }
    }

    async fn respond(&mut self, id: &Value, result: Value) {
        let frame = json!({"jsonrpc": "2.0", "id": id, "result": result});
        let line = format!("{frame}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    /// The ids of the requests withdrawn before the client goes quiet for [`NEVER`].
    async fn withdrawn(&mut self) -> Vec<Value> {
        let mut withdrawn = Vec::new();
        while let Ok(Ok(Some(line))) = tokio::time::timeout(NEVER, self.lines.next_line()).await {
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["method"] == uniji_protocol::question::CANCEL_REQUEST {
                withdrawn.push(frame["params"]["requestId"].clone());
            }
        }
        withdrawn
    }

    /// Every frame from the resolution of `permission_id` through both the reply to
    /// `id` and the entry's patch, and that reply.
    async fn heard_since_resolution(
        &mut self,
        id: i64,
        permission_id: &str,
    ) -> (Vec<String>, Value) {
        let mut heard = Vec::new();
        let mut reply = Value::Null;
        let mut patched = false;
        while !patched || reply.is_null() {
            let frame = self.frame().await;
            let update = &frame["params"]["update"];
            // The session is active here, so the question also comes as ACP's request, withdrawn
            // once answered; the respond method is what this case reads.
            if ["session/request_permission", "$/cancel_request"]
                .contains(&frame["method"].as_str().unwrap_or_default())
            {
                continue;
            }
            let name = if frame["id"] == id {
                reply = frame.clone();
                "reply"
            } else if frame["method"] == notification::PERMISSION_RESOLVED {
                assert_eq!(frame["params"]["permissionId"], permission_id);
                "resolved"
            } else if update["sessionUpdate"] == "_sh.uniji/permission"
                && !update["outcome"].is_null()
            {
                patched = true;
                "patch"
            } else if heard.is_empty() {
                continue;
            } else {
                "other"
            };
            heard.push(name.to_string());
        }
        (heard, reply)
    }
}

/// `docs/protocol/permissions.md` § The life of a request, on the wire of both
/// clients answering one permission at once.
#[tokio::test]
async fn two_connections_answering_at_once_are_told_in_one_order() {
    let (state, mut events, asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let mut clients = [Connected::to(&state).await, Connected::to(&state).await];
    for client in &mut clients {
        client.resume(2, &session_id).await;
    }

    let mut options = Vec::new();
    for round in 0..8 {
        prompt(&state, &session_id, "write the file").await;
        let permission_id = next_request(&mut events).await.permission_id;
        let id = 10 + round;
        for (client, option) in clients.iter_mut().zip(["allow", "reject"]) {
            let params = json!({"permissionId": permission_id,
                "outcome": {"outcome": "selected", "optionId": option}});
            client
                .request(id, method::PERMISSION_RESPOND, &params)
                .await;
        }
        let [first, second] = &mut clients;
        let (first, second) = tokio::join!(
            first.heard_since_resolution(id, &permission_id),
            second.heard_since_resolution(id, &permission_id),
        );
        let (won, lost, option) = match (&first.1["error"], &second.1["error"]) {
            (Value::Null, Value::Object(_)) => (first, second, "allow"),
            (Value::Object(_), Value::Null) => (second, first, "reject"),
            both => panic!("one answer wins: {both:?}"),
        };

        assert_eq!(won.1["result"], json!({}));
        let (head, rest) = won.0.split_at(2);
        assert_eq!(head, ["resolved", "reply"], "{:?}", won.0);
        assert!(rest.contains(&"patch".to_string()), "{:?}", won.0);

        assert_eq!(lost.1["error"]["code"], error_code::UNKNOWN_PERMISSION);
        assert_eq!(
            lost.1["error"]["data"],
            json!({"outcome": {"outcome": "selected", "optionId": option}})
        );
        assert_eq!(lost.0[0], "resolved", "{:?}", lost.0);
        for heard in [&won.0, &lost.0] {
            let resolutions = heard.iter().filter(|name| *name == "resolved").count();
            assert_eq!(resolutions, 1, "{heard:?}");
        }
        options.push(option.to_string());
        turn_ends(&mut events, &session_id).await;
    }
    assert_eq!(
        asked.selected(),
        options,
        "the agent heard the winners alone"
    );
}

/// An option the agent never offered is refused outright. The daemon does not
/// translate it, does not substitute a neighbour, and above all does not fall
/// back to something allow-shaped — any of those would be the daemon choosing.
#[tokio::test]
async fn an_option_the_agent_never_offered_is_invalid_params_and_leaves_it_pending() {
    let (state, mut events, asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    let refused = answer(&state, &request.permission_id, "allow_everything_forever")
        .await
        .expect_err("an unoffered option is refused");
    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert!(
        asked.outcomes().is_empty(),
        "a refused answer must not reach the agent in any form"
    );

    // The request survives its own refusal — one client's typo must not strand
    // another client's prompt on something nobody can answer any more.
    assert_eq!(state.asks.permissions.pending_for(&session_id).len(), 1);
    answer(&state, &request.permission_id, "allow")
        .await
        .expect("the request is still answerable");
    turn_ends(&mut events, &session_id).await;
    assert_eq!(asked.selected(), ["allow"]);
}

/// Every entry the session recorded, after the turn is over.
async fn entries(state: &Arc<SharedState>, session_id: &str) -> Vec<EntryBody> {
    let transcript = {
        let sessions = state.sessions.lock().await;
        sessions
            .get(session_id)
            .expect("the session is in the session list")
            .transcript
            .clone()
    };
    let entries = transcript.lock().await;
    entries.iter().map(|entry| entry.body.clone()).collect()
}

fn only_permission(entries: &[EntryBody]) -> &PermissionBody {
    let mut found = entries.iter().filter_map(|body| match body {
        EntryBody::Permission(body) => Some(body),
        _ => None,
    });
    let body = found.next().expect("the request was recorded");
    assert!(found.next().is_none(), "one entry per request");
    body
}

/// The whole point of the carriage: a human deciding is shown *what* they are
/// deciding, and the diff they are shown is the same value the write itself
/// records rather than a second rendering of it.
#[tokio::test]
async fn a_permission_carries_the_change_it_is_asking_to_make() {
    let (state, mut events, _asked) = asking_daemon_proposing(writing_main());
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    // The path is relative as the adapter sent it, resolved where a session with no `cwd` runs.
    let main_rs = json!([{"path": std::env::current_dir().expect("a cwd").join("src/main.rs")}]);
    let request = next_request(&mut events).await;
    let proposed = requested_call(&request);
    assert_eq!(
        proposed["content"][0],
        json!({"type": "content", "content": {"type": "text", "text": "Replacing the entry point"}}),
        "the text the adapter sent reaches the card",
    );
    assert_eq!(proposed["locations"], main_rs);
    assert_eq!(
        proposed["content"][1]["type"], "diff",
        "the change is on the request, not only in the transcript behind it",
    );

    answer(&state, &request.permission_id, "allow")
        .await
        .expect("a client may answer");
    turn_ends(&mut events, &session_id).await;

    let entries = entries(&state, &session_id).await;
    let permission = called(only_permission(&entries));
    assert_eq!(
        permission["content"][0],
        json!({"type": "content", "content": {"type": "text", "text": "Replacing the entry point"}})
    );
    assert_eq!(permission["locations"], main_rs);

    // The same diff, not a second representation: the call's content and the
    // request lift through one producer, so this is value equality.
    let written: Vec<Value> = entries
        .iter()
        .filter(|body| matches!(body, EntryBody::ToolCallUpdate(_)))
        .map(wire)
        .filter_map(|body| body["content"].as_array().cloned())
        .flatten()
        .filter(|item| item["type"] == "diff")
        .collect();
    assert_eq!(written.len(), 1, "the write is in the call's content");
    assert_eq!(
        permission["content"][1], written[0],
        "the diff proposed and the diff recorded are one value",
    );
}

/// The calls and asks recorded, in order.
fn calls_and_asks(entries: &[EntryBody]) -> Vec<Value> {
    entries
        .iter()
        .map(wire)
        .filter(|body| {
            body["sessionUpdate"] == "tool_call_update"
                || body["sessionUpdate"] == "_sh.uniji/permission"
        })
        .map(|body| {
            json!([
                body["sessionUpdate"],
                body["toolCallId"],
                body["title"],
                body["status"]
            ])
        })
        .collect()
}

/// `docs/protocol/permissions.md` § The subject's call
#[tokio::test]
async fn a_subject_naming_a_first_seen_call_creates_its_entry_ahead_of_the_ask() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    next_request(&mut events).await;

    assert_eq!(
        calls_and_asks(&entries(&state, &session_id).await),
        [
            json!([
                "tool_call_update",
                PROPOSED_CALL_ID,
                "Write src/main.rs",
                null
            ]),
            json!(["_sh.uniji/permission", null, "Write src/main.rs", null]),
        ]
    );
}

/// `docs/protocol/permissions.md` § The subject's call. The call's own report is still
/// queued when the request arrives, and lands first.
#[tokio::test]
async fn a_subject_naming_a_known_call_updates_its_entry_in_place() {
    let (state, mut events, _asked) = asking_daemon_proposing(StubProposal {
        announced: true,
        ..writing_main()
    });
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    next_request(&mut events).await;

    let entries = entries(&state, &session_id).await;
    assert_eq!(
        calls_and_asks(&entries),
        [
            json!([
                "tool_call_update",
                PROPOSED_CALL_ID,
                "Write src/main.rs",
                "pending"
            ]),
            json!(["_sh.uniji/permission", null, "Write src/main.rs", null]),
        ]
    );
    let call = entries
        .iter()
        .find(|body| matches!(body, EntryBody::ToolCallUpdate(_)))
        .map(wire)
        .expect("the call");
    assert_eq!(call["content"][1]["type"], "diff", "{call}");
}

/// ACP obliges an adapter to send a call id and nothing else, and that request
/// still records exactly the entry it always did. The fields are additive: an
/// adapter that describes nothing is a case to render, not one to fail.
#[tokio::test]
async fn a_request_that_describes_nothing_records_what_it_always_did() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    let proposed = requested_call(&request);
    assert!(proposed.get("content").is_none(), "{proposed}");
    assert!(proposed.get("locations").is_none(), "{proposed}");

    answer(&state, &request.permission_id, "allow")
        .await
        .expect("a client may answer");
    turn_ends(&mut events, &session_id).await;

    let entries = entries(&state, &session_id).await;
    let permission = only_permission(&entries);
    assert_eq!(permission.title, "Write src/main.rs");
    let call = called(permission);
    assert!(call.get("content").is_none(), "{call}");
    assert!(call.get("locations").is_none(), "{call}");
    // Carried even here: the id is the one field ACP always sends, so its
    // absence would mean the daemon dropped it rather than that nobody sent it.
    assert_eq!(call["toolCallId"], PROPOSED_CALL_ID);
}

#[tokio::test]
async fn a_dismissed_request_reaches_the_agent_cancelled_and_the_turn_goes_on() {
    let (state, mut events, asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    respond(
        &state,
        &request.permission_id,
        v2::RequestPermissionOutcome::Cancelled(v2::CancelledPermissionOutcome::new()),
    )
    .await
    .expect("a client may dismiss a request");

    assert_eq!(wire(&turn_ends(&mut events, &session_id).await), "end_turn");
    assert_eq!(
        asked.outcomes().iter().map(wire).collect::<Vec<_>>(),
        [json!({"outcome": "cancelled"})]
    );
    assert_eq!(state.asks.permissions.pending_for(&session_id).len(), 0);
}

/// An answer the registry accepted is what the entry records, even when the
/// handler is dropped before it reads that answer.
#[tokio::test]
async fn a_lease_dropped_after_an_answer_records_that_answer() {
    let (state, _events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let transcript = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .expect("the session")
        .transcript
        .clone();
    let allow = v2::PermissionOption::new("allow", "Allow", v2::PermissionOptionKind::AllowOnce);
    let (params, _answer) = state.asks.permissions.register(
        None,
        session_id.clone(),
        RequestedPermission {
            title: "answered".to_string(),
            options: vec![allow.clone()],
            ..RequestedPermission::default()
        },
        AskScope::Turn,
        |_| Ok(()),
    );
    let pending = PermissionBody {
        permission_id: params.permission_id.clone(),
        title: "answered".to_string(),
        description: None,
        subject: None,
        options: vec![allow],
        outcome: None,
        requested_at: 1,
        decided_at: None,
        meta: None,
    };
    let held = pending.clone();
    let entry_id = record_entry(&state, &session_id, &transcript, move |_| {
        EntryBody::Permission(held)
    })
    .await;
    let lease = Lease::<Permission>::new(
        state.clone(),
        params.permission_id.clone(),
        Some(Recorded {
            session_id: session_id.clone(),
            transcript: transcript.clone(),
            entry_id,
            pending,
        }),
    );

    answer(&state, &params.permission_id, "allow")
        .await
        .expect("a client answers");
    drop(lease);

    let recorded = tokio::time::timeout(SOON, async {
        loop {
            let found = transcript
                .lock()
                .await
                .iter()
                .find_map(|entry| match &entry.body {
                    EntryBody::Permission(body) if body.outcome.is_some() => Some(body.clone()),
                    _ => None,
                });
            if let Some(body) = found {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the entry records how it ended");
    assert_eq!(
        wire(&recorded.outcome),
        json!({"outcome": "selected", "optionId": "allow"})
    );
}

/// D16 and D28: an agent withdrawing, or its adapter exiting, drops the handler
/// holding the request; its lease still records the ending and reports the row.
#[tokio::test]
async fn a_dropped_lease_records_the_entry_cancelled_and_reports_the_session() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let transcript = state
        .sessions
        .lock()
        .await
        .get(&session_id)
        .expect("the session")
        .transcript
        .clone();
    let (params, _answer) = state.asks.permissions.register(
        None,
        session_id.clone(),
        RequestedPermission {
            title: "late".to_string(),
            ..RequestedPermission::default()
        },
        AskScope::Turn,
        |_| Ok(()),
    );
    let pending = PermissionBody {
        permission_id: params.permission_id.clone(),
        title: "late".to_string(),
        description: None,
        subject: None,
        options: Vec::new(),
        outcome: None,
        requested_at: 1,
        decided_at: None,
        meta: None,
    };
    let held = pending.clone();
    let entry_id = record_entry(&state, &session_id, &transcript, move |_| {
        EntryBody::Permission(held)
    })
    .await;

    drop(Lease::<Permission>::new(
        state.clone(),
        params.permission_id.clone(),
        Some(Recorded {
            session_id: session_id.clone(),
            transcript: transcript.clone(),
            entry_id,
            pending,
        }),
    ));

    tokio::time::timeout(SOON, async {
        let mut resolved = false;
        loop {
            match events.recv().await.map(|sequenced| sequenced.event) {
                Ok(Event::PermissionResolved(done))
                    if done.permission_id == params.permission_id =>
                {
                    resolved = true;
                }
                Ok(Event::SessionChanged(changed))
                    if resolved && changed.session.id == session_id =>
                {
                    return;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the withdrawal is resolved, then the row reported");

    let recorded = tokio::time::timeout(SOON, async {
        loop {
            let found = transcript
                .lock()
                .await
                .iter()
                .find_map(|entry| match &entry.body {
                    EntryBody::Permission(body) if body.outcome.is_some() => Some(body.clone()),
                    _ => None,
                });
            if let Some(body) = found {
                return body;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the entry records how it ended");
    assert_eq!(wire(&recorded.outcome), json!({"outcome": "cancelled"}));
    assert!(recorded.decided_at.is_some());
}

/// D28: a request pending when the daemon stopped restores as cancelled.
#[tokio::test]
async fn a_pending_entry_restores_cancelled() {
    let dir = tempfile::tempdir().expect("temp dir");
    let session_id = {
        let (state, mut events, _asked) =
            asking_daemon_at(dir.path().to_path_buf(), StubProposal::default());
        let session_id = new_session(&state).await;
        prompt(&state, &session_id, "write the file").await;
        next_request(&mut events).await;
        session_id
    };

    let restored = restore(dir.path()).await;
    let transcript = restored
        .sessions
        .get(&session_id)
        .expect("the session restores")
        .transcript
        .lock()
        .await
        .clone();
    let outcomes: Vec<Value> = transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::Permission(body) => Some(wire(&body.outcome)),
            _ => None,
        })
        .collect();
    assert_eq!(outcomes, [json!({"outcome": "cancelled"})]);
}

/// One request, two places: what a client is pushed and what the transcript
/// records are the same title, subject and options.
#[tokio::test]
async fn the_push_and_the_entry_carry_the_same_request() {
    let (state, mut events, _asked) = asking_daemon_proposing(writing_main());
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;

    let request = next_request(&mut events).await;
    let entries = entries(&state, &session_id).await;
    let entry = only_permission(&entries);
    assert_eq!(entry.permission_id, request.permission_id);
    assert_eq!(entry.title, request.title);
    assert_eq!(entry.description, request.description);
    assert_eq!(entry.subject, request.subject);
    assert_eq!(entry.options, request.options);
}

/// `docs/protocol/permissions.md` § Asking every connection: the request goes to each connection
/// where the session is active, the first answer wins, and the others are withdrawn.
#[tokio::test]
async fn a_permission_is_asked_where_its_session_is_active_and_the_first_answer_wins() {
    let (state, mut events, asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let mut active = [Connected::to(&state).await, Connected::to(&state).await];
    for client in &mut active {
        client.resume(2, &session_id).await;
    }
    let mut watching = Connected::to(&state).await;

    prompt(&state, &session_id, "write the file").await;
    let raised = next_request(&mut events).await;
    let [first, second] = &mut active;
    let (first_asked, second_asked) = tokio::join!(first.asked(), second.asked());
    for request in [&first_asked, &second_asked] {
        assert_eq!(request["method"], "session/request_permission");
        assert_eq!(request["params"]["sessionId"], session_id.as_str());
        assert_eq!(
            request["params"]["_meta"]["sh.uniji/permission"]["permissionId"],
            raised.permission_id.as_str()
        );
    }

    first
        .respond(
            &first_asked["id"],
            json!({"outcome": {"outcome": "selected", "optionId": "allow"}}),
        )
        .await;
    let (first_withdrawn, second_withdrawn, watcher_withdrawn) =
        tokio::join!(first.withdrawn(), second.withdrawn(), watching.withdrawn());
    assert_eq!(asked.selected(), ["allow"]);
    assert_eq!(first_withdrawn, Vec::<Value>::new());
    assert_eq!(second_withdrawn, [second_asked["id"].clone()]);
    assert_eq!(watcher_withdrawn, Vec::<Value>::new());
}

/// An answer through `_sh.uniji/permission/respond` withdraws every request still open.
#[tokio::test]
async fn an_answer_through_respond_withdraws_every_request() {
    let (state, mut events, asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let mut client = Connected::to(&state).await;
    client.resume(2, &session_id).await;

    prompt(&state, &session_id, "write the file").await;
    let raised = next_request(&mut events).await;
    let request = client.asked().await;
    answer(&state, &raised.permission_id, "allow")
        .await
        .expect("the answer lands");
    assert_eq!(client.withdrawn().await, [request["id"].clone()]);
    assert_eq!(asked.selected(), ["allow"]);

    let late = json!({"outcome": {"outcome": "selected", "optionId": "reject"}});
    client.respond(&request["id"], late).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(
        asked.selected(),
        ["allow"],
        "a withdrawn request's answer is ignored"
    );
}

/// A connection the session becomes active on after the question was raised is asked it then.
#[tokio::test]
async fn a_resume_asks_what_the_session_holds_pending() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    prompt(&state, &session_id, "write the file").await;
    let raised = next_request(&mut events).await;

    let mut client = Connected::to(&state).await;
    client.resume(2, &session_id).await;
    let request = client.asked().await;
    assert_eq!(
        request["params"]["_meta"]["sh.uniji/permission"]["permissionId"],
        raised.permission_id.as_str()
    );

    client
        .request(3, method::CLOSE, &json!({ "sessionId": session_id }))
        .await;
    assert_eq!(client.withdrawn().await, [request["id"].clone()]);
}

/// The protocol's session-state page § Turn state in a list: a connection on which a session is
/// not active reads its turn from pushed rows, each stating what `state_update` says on the
/// connection where it is.
#[tokio::test]
async fn a_connection_without_the_session_reads_its_turn_from_rows() {
    let (state, mut events, _asked) = asking_daemon();
    let session_id = new_session(&state).await;
    let mut watching = Connected::to(&state).await;
    watching
        .request(2, method::SUBSCRIBE, &json!({"topic": "sessions"}))
        .await;
    while watching.frame().await["id"] != 2 {}
    let mut active = Connected::to(&state).await;
    active.resume(2, &session_id).await;

    prompt(&state, &session_id, "write the file").await;
    let request = tokio::time::timeout(SOON, async {
        loop {
            if let Event::PermissionRequested(params) =
                events.recv().await.expect("the stream stays open").event
            {
                return params;
            }
        }
    })
    .await
    .expect("the agent asks");
    answer(&state, &request.permission_id, "reject")
        .await
        .expect("a client may answer");
    turn_ends(&mut events, &session_id).await;

    let rows = heard_states(&mut watching, &session_id).await;
    let updates = heard_states(&mut active, &session_id).await;
    let turn = ["running", "requires_action", "running", "idle"].map(String::from);
    assert_eq!(
        rows.updates,
        [] as [String; 0],
        "not active, so no state_update"
    );
    assert_eq!(rows.rows, turn, "each row states the turn's state");
    assert_eq!(updates.updates, turn);
}

#[derive(Default)]
struct HeardStates {
    rows: Vec<String>,
    updates: Vec<String>,
}

/// The states `session_id`'s pushed rows and `state_update`s stated, each without repeats, until
/// the client goes quiet for [`NEVER`].
async fn heard_states(client: &mut Connected, session_id: &str) -> HeardStates {
    let mut heard = HeardStates::default();
    while let Ok(Ok(Some(line))) = tokio::time::timeout(NEVER, client.lines.next_line()).await {
        let frame: Value = serde_json::from_str(&line).expect("json");
        let params = &frame["params"];
        let (into, stated) = if frame["method"] == notification::SESSION_CHANGED
            && params["session"]["sessionId"] == session_id
        {
            (
                &mut heard.rows,
                &params["session"]["_meta"]["sh.uniji/session"]["state"],
            )
        } else if params["update"]["sessionUpdate"] == "state_update"
            && params["sessionId"] == session_id
        {
            (&mut heard.updates, &params["update"]["state"])
        } else {
            continue;
        };
        let stated = stated.as_str().expect("a stated state").to_string();
        if into.last() != Some(&stated) {
            into.push(stated);
        }
    }
    heard
}

/// The protocol's tool calls page § What each kind carries, `description`.
#[tokio::test]
async fn a_shell_calls_description_is_on_its_approval_and_outlives_its_output_and_a_restart() {
    let dir = tempfile::tempdir().expect("temp dir");
    let marks = json!({"source": {"type": "builtin"}, "description": "Rebuild the site"});
    let session_id = {
        let (state, mut events, _asked) = asking_daemon_at(
            dir.path().to_path_buf(),
            StubProposal {
                shell_described: Some("Rebuild the site"),
                ..StubProposal::default()
            },
        );
        let session_id = new_session(&state).await;
        prompt(&state, &session_id, "write the file").await;

        let request = next_request(&mut events).await;
        assert_eq!(
            requested_call(&request)["_meta"]["sh.uniji/toolCall"],
            marks
        );
        answer(&state, &request.permission_id, "allow")
            .await
            .expect("a client may answer");
        turn_ends(&mut events, &session_id).await;
        session_id
    };

    let restored = restore(dir.path()).await;
    let session = restored.sessions.get(&session_id).expect("restores");
    let transcript = session.transcript.lock().await;
    let bodies: Vec<Value> = transcript.iter().map(|entry| wire(&entry.body)).collect();
    let call = bodies
        .iter()
        .find(|body| body["toolCallId"] == PROPOSED_CALL_ID)
        .expect("the call is held");
    assert_eq!(call["content"][0]["content"]["text"], "built");
    assert_eq!(call["_meta"]["sh.uniji/toolCall"], marks);
    let asked = bodies
        .iter()
        .find(|body| body["sessionUpdate"] == "_sh.uniji/permission")
        .expect("the ask is held");
    assert_eq!(
        asked["subject"]["toolCall"]["_meta"]["sh.uniji/toolCall"],
        marks
    );
}
