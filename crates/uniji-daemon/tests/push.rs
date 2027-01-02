//! Push, end to end: real stub agents, the real status path, and a fake service
//! on a local socket. The protocol's push page

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::calls::{acp_session_id, allow, bound, start};
use agent_client_protocol::v1::schema::{
    CompactionStatus, CompactionUpdate, SessionUpdate, ToolCall, ToolCallStatus, ToolCallUpdate,
    ToolCallUpdateFields, ToolKind,
};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, UnixStream};
use tokio::sync::broadcast;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::push::{Timings, phone};
use uniji_daemon::restore::restore;
use uniji_daemon::sequence::SequencedEvent;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, Gate, PermissionLog, PromptLog, StubAsk, StubProposal, Wake, asking_stub_runner,
    dies_once_runner, erroring_stub_runner, harness_pushing, sequenced_asking_stub_runner,
    waking_stub_runner,
};
use uniji_protocol::daemon::DaemonRequest;
use uniji_protocol::daemon::NeedsUserRequest;
use uniji_protocol::initialize::InitializeRequestExt as _;
use uniji_protocol::{
    Envelope,
    event::Event,
    initialize::{Implementation, InitializeRequest},
    notification,
    prompt::{PromptRequest, PromptRequestExt},
    push::{ClientPresenceNotification, PushEvent, PushKey, PushRegisterRequest},
    request::ClientRequest,
    session::{
        DismissAttentionRequest, ListSessionsRequest, NewSessionRequest, ResumeSessionRequest,
        SessionId, SessionInfo, SessionMark, SetMarkRequest,
    },
};
use uniji_server::devices::{DEVICES_FILE, DeviceStore};

/// Generous, since only a failure waits it out and the gate runs under load.
const SOON: Duration = Duration::from_secs(30);
/// Past both timers of [`QUICK`], so a push that was going to fire has.
const NEVER: Duration = Duration::from_millis(500);
const SECRET_PROMPT: &str = "the session text that must stay home";
const QUICK: Timings = Timings {
    hold: Duration::from_millis(50),
    debounce: Duration::from_millis(50),
    request_timeout: Duration::from_millis(300),
};

#[derive(Clone, Default)]
pub(crate) struct PushService {
    url: String,
    received: Arc<Mutex<Vec<(String, Value)>>>,
    answers: Arc<Mutex<VecDeque<u16>>>,
    mute: Arc<std::sync::atomic::AtomicBool>,
}

impl PushService {
    pub(crate) async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
        let service = Self {
            url: format!("http://{}", listener.local_addr().expect("bound")),
            ..Self::default()
        };
        let serving = service.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let serving = serving.clone();
                tokio::spawn(async move { serving.answer(stream).await });
            }
        });
        service
    }

    async fn answer(&self, stream: tokio::net::TcpStream) {
        let mut reader = BufReader::new(stream);
        let mut request_line = String::new();
        reader
            .read_line(&mut request_line)
            .await
            .expect("a request");
        let mut length = 0;
        loop {
            let mut header = String::new();
            reader.read_line(&mut header).await.expect("a header");
            if header.trim().is_empty() {
                break;
            }
            if let Some((name, value)) = header.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                length = value.trim().parse().expect("a length");
            }
        }
        let mut body = vec![0; length];
        reader.read_exact(&mut body).await.expect("a body");
        let path = request_line
            .split(' ')
            .nth(1)
            .unwrap_or_default()
            .to_string();
        self.received
            .lock()
            .expect("unpoisoned")
            .push((path, serde_json::from_slice(&body).expect("json")));
        if self.mute.load(std::sync::atomic::Ordering::SeqCst) {
            std::future::pending::<()>().await;
        }
        let status = self
            .answers
            .lock()
            .expect("unpoisoned")
            .pop_front()
            .unwrap_or(200);
        let reply =
            format!("HTTP/1.1 {status} X\r\ncontent-length: 0\r\nconnection: close\r\n\r\n");
        let _ = reader.get_mut().write_all(reply.as_bytes()).await;
    }

    pub(crate) fn pushes(&self) -> Vec<Value> {
        self.received
            .lock()
            .expect("unpoisoned")
            .iter()
            .map(|(_, body)| body.clone())
            .collect()
    }

    fn events(&self) -> Vec<String> {
        self.pushes()
            .iter()
            .map(|push| push["event"].as_str().expect("an event").to_string())
            .collect()
    }

    pub(crate) async fn until_pushed(&self, count: usize) {
        tokio::time::timeout(SOON, async {
            while self.pushes().len() < count {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{count} pushes, got {:?}", self.pushes()));
    }
}

const ALL: [PushEvent; 4] = [
    PushEvent::NeedsUser,
    PushEvent::Finished,
    PushEvent::Failed,
    PushEvent::Lost,
];

async fn register(state: &Arc<SharedState>, service: &PushService, events: &[PushEvent]) {
    register_as(state, service, events, "token", None)
        .await
        .expect("registered");
}

async fn register_as(
    state: &Arc<SharedState>,
    service: &PushService,
    events: &[PushEvent],
    send_token: &str,
    key: Option<PushKey>,
) -> Result<Vec<PushEvent>, uniji_protocol::RpcError> {
    state
        .push
        .register(
            PushRegisterRequest {
                push_url: service.url.clone(),
                send_token: send_token.to_string(),
                events: events.to_vec(),
                key,
            },
            None,
        )
        .await
}

async fn new_session_with(state: &Arc<SharedState>, notify: Option<bool>) -> SessionId {
    start(
        state,
        match notify {
            Some(notify) => NewSessionRequest::default().with_notify(notify),
            None => NewSessionRequest::default(),
        },
    )
    .await
}

async fn new_session(state: &Arc<SharedState>) -> SessionId {
    new_session_with(state, None).await
}

async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    let _ = handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            SECRET_PROMPT.to_string(),
        )),
        state,
    )
    .await;
}

fn asking(
    data_dir: &std::path::Path,
    timings: Timings,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>) {
    harness_pushing(
        data_dir,
        vec![(
            "stub".to_string(),
            asking_stub_runner("acp", PermissionLog::new(), StubProposal::default()),
        )],
        timings,
    )
}

fn plain(
    data_dir: &std::path::Path,
) -> (Arc<SharedState>, broadcast::Receiver<SequencedEvent>, Wake) {
    let wake = Wake::new();
    let (state, events) = harness_pushing(
        data_dir,
        vec![(
            "stub".to_string(),
            waking_stub_runner(
                "stub",
                None,
                CancelLog::new(),
                wake.clone(),
                PromptLog::new(),
                None,
            ),
        )],
        QUICK,
    );
    (state, events, wake)
}

async fn turn_ended(events: &mut broadcast::Receiver<SequencedEvent>, session: &SessionId) {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events.recv().await.expect("the daemon is still publishing");
            if event
                .event
                .turn_end()
                .is_some_and(|params| params.session_id == *session)
            {
                return;
            }
        }
    })
    .await
    .expect("the turn ends");
}

async fn permission_asked(events: &mut broadcast::Receiver<SequencedEvent>) -> String {
    tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionRequested(params),
                ..
            }) = events.recv().await
            {
                return params.permission_id;
            }
        }
    })
    .await
    .expect("the agent asks")
}

fn temp() -> tempfile::TempDir {
    tempfile::tempdir().expect("a temp dir")
}

#[tokio::test]
async fn finished_fires_with_its_event_and_collapse_id_and_no_session_text() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;

    prompt(&state, &session).await;
    service.until_pushed(1).await;

    assert_eq!(service.events(), ["finished"]);
    let received = service.received.lock().expect("unpoisoned").clone();
    assert_eq!(received[0].0, "/v1/push");
    let body = &received[0].1;
    assert_eq!(body["sendToken"], "token");
    let collapse = body["collapseId"].as_str().expect("a collapse id");
    assert!(!collapse.is_empty() && collapse.len() <= 64);
    assert_eq!(
        body.as_object().expect("an object").len(),
        3,
        "only sendToken, event and collapseId leave the daemon: {body}"
    );
    let raw = body.to_string();
    assert!(
        !raw.contains(SECRET_PROMPT) && !raw.contains(&session),
        "{raw}"
    );
}

#[tokio::test]
async fn revoking_a_device_drops_the_bindings_it_registered() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    let store = DeviceStore::open(&dir.path().join(DEVICES_FILE)).expect("opens");
    let phone_a = store.provision("phone a", "token-a").expect("provisions");
    let phone_b = store.provision("phone b", "token-b").expect("provisions");
    state.push.follow_devices(store.clone());
    for (send_token, device) in [("a", &phone_a), ("b", &phone_b)] {
        state
            .push
            .register(
                PushRegisterRequest {
                    push_url: service.url.clone(),
                    send_token: send_token.to_string(),
                    events: ALL.to_vec(),
                    key: None,
                },
                Some(device.clone()),
            )
            .await
            .expect("registered");
    }

    store.revoke(&phone_a.to_string()).expect("revokes");
    let push_file = dir.path().join("push.json");
    tokio::time::timeout(SOON, async {
        loop {
            let held = std::fs::read_to_string(&push_file).expect("written");
            if !held.contains(r#""sendToken": "a""#) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the revoked device's binding was dropped in time");

    let session = new_session(&state).await;
    prompt(&state, &session).await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;
    let tokens: Vec<Value> = service
        .received
        .lock()
        .expect("unpoisoned")
        .iter()
        .map(|(_, body)| body["sendToken"].clone())
        .collect();
    assert_eq!(tokens, [json!("b")]);
}

#[tokio::test]
async fn a_revoked_device_cannot_register_after_its_bindings_are_dropped() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    let store = DeviceStore::open(&dir.path().join(DEVICES_FILE)).expect("opens");
    let phone = store.provision("phone", "token-phone").expect("provisions");
    let witness = store
        .provision("witness", "token-witness")
        .expect("provisions");
    state.push.follow_devices(store.clone());
    let request = |send_token: &str| PushRegisterRequest {
        push_url: service.url.clone(),
        send_token: send_token.to_string(),
        events: ALL.to_vec(),
        key: None,
    };
    for (send_token, device) in [("revoked", &phone), ("witness", &witness)] {
        state
            .push
            .register(request(send_token), Some(device.clone()))
            .await
            .expect("registered");
    }

    store.revoke(&phone.to_string()).expect("revokes");
    let push_file = dir.path().join("push.json");
    tokio::time::timeout(SOON, async {
        loop {
            let held = std::fs::read_to_string(&push_file).expect("written");
            if !held.contains(r#""sendToken": "revoked""#) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("keep_paired dropped the revoked device's binding in time");

    let refused = state
        .push
        .register(request("revoked"), Some(phone.clone()))
        .await
        .expect_err("a revoked device cannot register");
    assert!(
        refused.message.contains("not paired"),
        "{}",
        refused.message
    );

    let session = new_session(&state).await;
    prompt(&state, &session).await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;
    let tokens: Vec<Value> = service
        .received
        .lock()
        .expect("unpoisoned")
        .iter()
        .map(|(_, body)| body["sendToken"].clone())
        .collect();
    assert_eq!(tokens, [json!("witness")]);
}

#[tokio::test]
async fn needs_you_fires_when_the_hold_passes() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, mut events) = asking(dir.path(), QUICK);
    register(&state, &service, &[PushEvent::NeedsUser]).await;
    let session = new_session(&state).await;
    tokio::spawn({
        let state = state.clone();
        async move { prompt(&state, &session).await }
    });

    let _asked = permission_asked(&mut events).await;
    service.until_pushed(1).await;
    assert_eq!(service.events(), ["needsUser"]);
    assert!(
        service.pushes()[0]["collapseId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
}

#[tokio::test]
async fn a_permission_answered_within_the_hold_sends_nothing() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, mut events) = asking(
        dir.path(),
        Timings {
            hold: Duration::from_millis(1500),
            ..QUICK
        },
    );
    register(&state, &service, &[PushEvent::NeedsUser]).await;
    let session = new_session(&state).await;
    tokio::spawn({
        let state = state.clone();
        async move { prompt(&state, &session).await }
    });

    allow(&state, permission_asked(&mut events).await).await;
    tokio::time::sleep(Duration::from_millis(1700)).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn a_failed_turn_sends_failed_and_no_finished() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events) = harness_pushing(
        dir.path(),
        vec![(
            "stub".to_string(),
            erroring_stub_runner("acp", "the credential expired"),
        )],
        QUICK,
    );
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;

    prompt(&state, &session).await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;

    assert_eq!(service.events(), ["failed"]);
    assert!(
        service.pushes()[0]["collapseId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
    assert!(!service.pushes()[0].to_string().contains("credential"));
}

#[tokio::test]
async fn an_unprompted_turn_that_works_finishes_after_a_failed_one() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    let acp = {
        let mut sessions = state.sessions.lock().await;
        let entry = sessions.get_mut(&session).expect("the session");
        entry.last_error = Some("an earlier turn failed".to_string());
        entry.acp_session_id.clone().expect("bound")
    };

    wake.say(&acp, SessionUpdate::ToolCall(ToolCall::new("call", "work")))
        .expect("the stub is up");
    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            "call",
            ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
        )),
    )
    .expect("the stub is up");
    wake.end(&acp).expect("the stub is up");
    service.until_pushed(1).await;
    assert_eq!(service.events(), ["finished"]);
}

#[tokio::test]
async fn a_compaction_between_turns_sends_nothing() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, mut events, wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    let acp = state.sessions.lock().await[&session]
        .acp_session_id
        .clone()
        .expect("bound");

    wake.say(
        &acp,
        SessionUpdate::CompactionUpdate(CompactionUpdate::new(
            "cmp_1",
            CompactionStatus::InProgress,
        )),
    )
    .expect("the stub is up");
    wake.say(
        &acp,
        SessionUpdate::CompactionUpdate(CompactionUpdate::new(
            "cmp_1",
            CompactionStatus::Completed,
        )),
    )
    .expect("the stub is up");
    turn_ended(&mut events, &session).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn a_hung_service_does_not_hold_another_sessions_push() {
    let dir = temp();
    let service = PushService::start().await;
    service
        .mute
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let wake = Wake::new();
    let (state, _events) = harness_pushing(
        dir.path(),
        vec![(
            "stub".to_string(),
            waking_stub_runner("stub", None, CancelLog::new(), wake, PromptLog::new(), None),
        )],
        Timings {
            request_timeout: Duration::from_secs(60),
            ..QUICK
        },
    );
    register(&state, &service, &ALL).await;
    let first = new_session(&state).await;
    let second = new_session(&state).await;

    prompt(&state, &first).await;
    service.until_pushed(1).await;
    prompt(&state, &second).await;
    service.until_pushed(2).await;

    let pushes = service.pushes();
    assert_ne!(pushes[0]["collapseId"], pushes[1]["collapseId"]);
}

#[tokio::test]
async fn lost_fires_when_the_adapter_dies_under_a_session() {
    let dir = temp();
    let service = PushService::start().await;
    let stop = Gate::closed();
    let (state, _events) = harness_pushing(
        dir.path(),
        vec![("stub".to_string(), dies_once_runner("acp", stop.clone()))],
        QUICK,
    );
    register(&state, &service, &ALL).await;
    let _session = new_session(&state).await;

    stop.open();
    service.until_pushed(1).await;
    assert_eq!(service.events(), ["lost"]);
    assert!(
        service.pushes()[0]["collapseId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
    );
}

#[tokio::test]
async fn a_turn_ending_with_background_work_open_is_silent_until_it_closes() {
    const CALL: &str = "call";
    const TASK: &str = "task";
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    let acp = state.sessions.lock().await[&session]
        .acp_session_id
        .clone()
        .expect("bound");

    wake.say(
        &acp,
        SessionUpdate::ToolCall(ToolCall::new(CALL, "sleep 60 &")),
    )
    .expect("the stub is up");
    wake.raw(
        &acp,
        &json!({
            "sessionUpdate": "async_task_spawned", "asyncTaskId": TASK, "name": "sleep 60",
            "taskType": "shell", "description": "", "showInTranscript": false,
            "canStop": true, "toolCallId": CALL,
        }),
    )
    .expect("the stub is up");
    wake.say(
        &acp,
        SessionUpdate::ToolCallUpdate(ToolCallUpdate::new(
            CALL,
            ToolCallUpdateFields::new().status(ToolCallStatus::Completed),
        )),
    )
    .expect("the stub is up");
    wake.end(&acp).expect("the stub is up");
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new(), "work is still open");

    wake.raw(
        &acp,
        &json!({"sessionUpdate": "async_task_state_update", "asyncTaskId": TASK, "state": "completed"}),
    )
    .expect("the stub is up");
    service.until_pushed(1).await;
    assert_eq!(service.events(), ["finished"]);
}

#[tokio::test]
async fn a_set_aside_session_sends_only_needs_you() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    handle_request(
        ClientRequest::SetMark(SetMarkRequest {
            session_id: session.clone(),
            mark: SessionMark::SetAside,
        }),
        &state,
    )
    .await
    .expect("set aside");

    prompt(&state, &session).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

const REASON: &str = "The draft is ready for a read";

async fn needs_user(state: &Arc<SharedState>, session: &SessionId) {
    let token = bound(state, session);
    uniji_daemon::ipc::handle_daemon_request(
        DaemonRequest::NeedsUser(NeedsUserRequest {
            token,
            reason: REASON.to_string(),
            details: None,
        }),
        state,
    )
    .await
    .expect("declares");
}

#[tokio::test]
async fn a_session_needing_a_user_sends_needs_you_and_no_finished() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(
        &state,
        &service,
        &[PushEvent::NeedsUser, PushEvent::Finished],
    )
    .await;
    let session = new_session(&state).await;

    needs_user(&state, &session).await;

    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), ["needsUser"]);
}

#[tokio::test]
async fn a_session_whose_agent_asks_for_a_person_says_it_takes_a_prompt() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register_keyed(&state, &service).await;
    let session = new_session(&state).await;

    needs_user(&state, &session).await;

    service.until_pushed(1).await;
    let detail = detail_of(&service.pushes()[0]);
    assert_eq!(detail["body"], REASON);
    assert_eq!(detail["takesPrompt"], true);
    assert!(detail.get("ask").is_none(), "{detail}");
}

#[tokio::test]
async fn a_real_prompt_lets_the_same_reason_be_told_again() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, mut events, _wake) = plain(dir.path());
    register(&state, &service, &[PushEvent::NeedsUser]).await;
    let session = new_session(&state).await;
    needs_user(&state, &session).await;
    service.until_pushed(1).await;

    prompt(&state, &session).await;
    // Declared mid-turn, the stub's later tool call would overtake it and clear it.
    turn_ended(&mut events, &session).await;
    needs_user(&state, &session).await;

    service.until_pushed(2).await;
    assert_eq!(service.events(), ["needsUser", "needsUser"]);
}

#[tokio::test]
async fn a_dismissed_request_repeated_pushes_nothing() {
    // The dismissal must land inside the hold: a reason once told stays quiet without it.
    const HELD: Duration = Duration::from_secs(2);
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events) = harness_pushing(
        dir.path(),
        vec![(
            "stub".to_string(),
            waking_stub_runner(
                "stub",
                None,
                CancelLog::new(),
                Wake::new(),
                PromptLog::new(),
                None,
            ),
        )],
        Timings {
            hold: HELD,
            ..QUICK
        },
    );
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    needs_user(&state, &session).await;

    handle_request(
        ClientRequest::DismissAttention(DismissAttentionRequest {
            session_id: session.clone(),
            reason: REASON.to_string(),
        }),
        &state,
    )
    .await
    .expect("dismisses");
    needs_user(&state, &session).await;

    tokio::time::sleep(HELD + NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn a_bind_after_a_restart_does_not_repeat_needs_you() {
    let dir = temp();
    let service = PushService::start().await;
    let session = {
        let (state, _events, _wake) = plain(dir.path());
        let session = new_session(&state).await;
        needs_user(&state, &session).await;
        session
    };
    let restored = restore(&dir.path().join("sessions")).await;

    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    state.sessions.lock().await.extend(restored.sessions);
    uniji_daemon::ipc::seed_push_with_restored(&state).await;
    handle_request(
        ClientRequest::Resume(ResumeSessionRequest {
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            replay_from: None,
            config_options: Vec::new(),
            session_id: session.clone(),
        }),
        &state,
    )
    .await
    .expect("binds");

    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn a_restart_seeding_a_session_already_bound_does_not_repeat_needs_you() {
    let dir = temp();
    let service = PushService::start().await;
    let session = {
        let (state, _events, _wake) = plain(dir.path());
        let session = new_session(&state).await;
        needs_user(&state, &session).await;
        session
    };
    let restored = restore(&dir.path().join("sessions")).await;

    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    state.sessions.lock().await.extend(restored.sessions);
    handle_request(
        ClientRequest::Resume(ResumeSessionRequest {
            system_prompt: None,
            mcp_servers: None,
            additional_directories: None,
            replay_from: None,
            config_options: Vec::new(),
            session_id: session.clone(),
        }),
        &state,
    )
    .await
    .expect("binds");
    uniji_daemon::ipc::seed_push_with_restored(&state).await;

    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn a_set_aside_session_needing_a_user_sends_nothing() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &[PushEvent::NeedsUser]).await;
    let session = new_session(&state).await;
    handle_request(
        ClientRequest::SetMark(SetMarkRequest {
            session_id: session.clone(),
            mark: SessionMark::SetAside,
        }),
        &state,
    )
    .await
    .expect("set aside");

    needs_user(&state, &session).await;

    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn events_a_binding_did_not_ask_for_are_not_sent() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &[PushEvent::Lost]).await;
    let session = new_session(&state).await;

    prompt(&state, &session).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn a_notify_false_session_sends_nothing_and_keeps_it_across_a_restart() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session_with(&state, Some(false)).await;

    prompt(&state, &session).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());

    let restored = restore(&dir.path().join("sessions")).await;
    assert!(!restored.sessions[&session].notify);
}

#[tokio::test]
async fn an_unattended_session_never_finishes_and_keeps_it_across_a_restart() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let unattended = start(&state, NewSessionRequest::default().with_unattended(true)).await;
    let attended = new_session(&state).await;

    prompt(&state, &unattended).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
    prompt(&state, &attended).await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), ["finished"]);

    let listed = handle_request(
        ClientRequest::ListSessions(ListSessionsRequest::default()),
        &state,
    )
    .await
    .expect("listed");
    let rows: Vec<SessionInfo> =
        serde_json::from_value(listed["sessions"].clone()).expect("rows decode");
    let reads = |id: &SessionId| {
        rows.iter()
            .find(|row| &row.id == id)
            .map(|row| row.uniji.unattended)
    };
    assert_eq!(
        (reads(&unattended), reads(&attended)),
        (Some(true), Some(false))
    );

    let restored = restore(&dir.path().join("sessions")).await;
    assert!(restored.sessions[&unattended].unattended);
    assert!(!restored.sessions[&attended].unattended);
}

#[tokio::test]
async fn a_session_restored_asleep_sends_nothing() {
    let dir = temp();
    let service = PushService::start().await;
    let session = {
        let (state, _events, _wake) = plain(dir.path());
        new_session(&state).await
    };
    let restored = restore(&dir.path().join("sessions")).await;

    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    state.sessions.lock().await.extend(restored.sessions);
    assert!(restored_row_publishes(&state, &session).await);

    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
}

async fn restored_row_publishes(state: &Arc<SharedState>, session: &SessionId) -> bool {
    handle_request(
        ClientRequest::SetMark(SetMarkRequest {
            session_id: session.clone(),
            mark: SessionMark::Pinned,
        }),
        state,
    )
    .await
    .is_ok()
}

#[tokio::test]
async fn a_gone_token_removes_the_binding() {
    let dir = temp();
    let service = PushService::start().await;
    service.answers.lock().expect("unpoisoned").push_back(410);
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;

    prompt(&state, &session).await;
    service.until_pushed(1).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events().len(), 1, "a 410 is not retried");

    prompt(&state, &session).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events().len(), 1, "the binding is gone");
    let file = std::fs::read_to_string(dir.path().join("push.json")).expect("written");
    assert!(!file.contains("token\""), "{file}");
}

#[tokio::test]
async fn a_server_error_is_retried_once() {
    let dir = temp();
    let service = PushService::start().await;
    service
        .answers
        .lock()
        .expect("unpoisoned")
        .extend([500, 500, 500]);
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;

    prompt(&state, &session).await;
    service.until_pushed(2).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events().len(), 2);
}

#[tokio::test]
async fn a_service_that_never_answers_is_retried_once_and_abandoned() {
    let dir = temp();
    let service = PushService::start().await;
    service
        .mute
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;

    tokio::time::timeout(SOON, prompt(&state, &session))
        .await
        .expect("a hung service does not hold a prompt");
    service.until_pushed(2).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events().len(), 2);
}

async fn until(what: &str, ready: impl Fn() -> bool) {
    tokio::time::timeout(SOON, async {
        while !ready() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

/// One real client connection to a daemon serving on a socket.
struct Client {
    stream: UnixStream,
}

impl Client {
    async fn connect(state: &Arc<SharedState>, dir: &std::path::Path) -> Self {
        let socket = dir.join("uniji.sock");
        if !socket.exists() {
            let listener = uniji_daemon::ipc::bind(&socket).expect("binds");
            tokio::spawn(uniji_daemon::ipc::serve_on(listener, state.clone()));
        }
        let mut client = Self {
            stream: UnixStream::connect(&socket).await.expect("connects"),
        };
        client
            .send(&Envelope::request(
                1i64,
                uniji_protocol::method::INITIALIZE,
                serde_json::to_value(InitializeRequest::uniji_client(Implementation::new(
                    "test", "0",
                )))
                .expect("serializes"),
            ))
            .await;
        let mut byte = [0];
        while client.stream.read(&mut byte).await.expect("an answer") == 1 && byte[0] != b'\n' {}
        client
    }

    async fn send(&mut self, envelope: &Envelope) {
        let mut line = serde_json::to_vec(envelope).expect("serializes");
        line.push(b'\n');
        self.stream.write_all(&line).await.expect("writes");
    }

    async fn present(&mut self, state: &Arc<SharedState>) {
        let params = ClientPresenceNotification {
            visible: true,
            since_activity: 0,
        };
        self.send(&Envelope::notification(
            notification::CLIENT_PRESENCE,
            serde_json::to_value(params).expect("serializes"),
        ))
        .await;
        let state = state.clone();
        until("the presence to land", move || state.push.anyone_present()).await;
    }
}

#[tokio::test]
async fn a_present_client_suppresses() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    let mut client = Client::connect(&state, dir.path()).await;
    client.present(&state).await;

    prompt(&state, &session).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), Vec::<String>::new());
    drop(client);
}

#[tokio::test]
async fn a_closed_connection_stops_suppressing() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    register(&state, &service, &ALL).await;
    let session = new_session(&state).await;
    let mut client = Client::connect(&state, dir.path()).await;
    client.present(&state).await;
    drop(client);
    let presence = state.clone();
    until("the close to land", move || !presence.push.anyone_present()).await;

    prompt(&state, &session).await;
    service.until_pushed(1).await;
    assert_eq!(service.events(), ["finished"]);
}

const PHONE_PRIVATE: [u8; 32] = [0x2a; 32];
const PHONE_AUTH: [u8; 16] = [0x17; 16];
/// A sealed record another implementation of the push cipher can open;
/// rewritten with `UPDATE_PUSH_RECORD=1`.
const DAEMON_RECORD: &str = "tests/push-record.json";

#[tokio::test]
async fn a_keyed_binding_gets_the_detail_sealed_to_its_key_and_an_unkeyed_one_none() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, mut events) = asking(dir.path(), QUICK);
    let key = phone::key(&PHONE_PRIVATE, &PHONE_AUTH);
    register_as(
        &state,
        &service,
        &[PushEvent::NeedsUser],
        "keyed",
        Some(key.clone()),
    )
    .await
    .expect("registered");
    register(&state, &service, &[PushEvent::NeedsUser]).await;
    let session = new_session(&state).await;
    tokio::spawn({
        let state = state.clone();
        let session = session.clone();
        async move { prompt(&state, &session).await }
    });

    let asked = tokio::time::timeout(SOON, async {
        loop {
            if let Ok(SequencedEvent {
                event: Event::PermissionRequested(params),
                ..
            }) = events.recv().await
            {
                return params.title;
            }
        }
    })
    .await
    .expect("the agent asks");
    service.until_pushed(2).await;

    let pushes = service.pushes();
    let keyed = pushes
        .iter()
        .find(|push| push["sendToken"] == "keyed")
        .expect("the keyed binding was pushed");
    let unkeyed = pushes
        .iter()
        .find(|push| push["sendToken"] == "token")
        .expect("the unkeyed binding was pushed");
    assert!(unkeyed.get("ciphertext").is_none(), "{unkeyed}");
    let ciphertext = keyed["ciphertext"].as_str().expect("a ciphertext");
    assert!(!ciphertext.contains(&session));

    let plaintext =
        phone::decrypt(ciphertext, &PHONE_PRIVATE, &PHONE_AUTH).expect("sealed to the phone");
    let detail: Value = serde_json::from_slice(&plaintext).expect("JSON");
    assert_eq!(detail["sessionId"], session.as_str());
    assert_eq!(detail["body"], asked.as_str());
    assert!(detail["title"].is_string());

    let record = json!({
        "uaPrivate": data_encoding::BASE64URL_NOPAD.encode(&PHONE_PRIVATE),
        "auth": data_encoding::BASE64URL_NOPAD.encode(&PHONE_AUTH),
        "p256dh": key.p256dh,
        "ciphertext": ciphertext,
        "plaintext": detail,
    });
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join(DAEMON_RECORD);
    if std::env::var_os("UPDATE_PUSH_RECORD").is_some() {
        let text = serde_json::to_string_pretty(&record).expect("JSON") + "\n";
        std::fs::write(&path, text).expect("written");
    }
    let committed: Value =
        serde_json::from_slice(&std::fs::read(&path).expect("the committed record")).expect("JSON");
    let committed_plaintext = phone::decrypt(
        committed["ciphertext"].as_str().expect("a ciphertext"),
        &PHONE_PRIVATE,
        &PHONE_AUTH,
    )
    .expect("the committed record is sealed to the test phone");
    assert_eq!(
        serde_json::from_slice::<Value>(&committed_plaintext).expect("JSON"),
        committed["plaintext"]
    );
}

#[tokio::test]
async fn register_refuses_a_key_that_cannot_seal() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, _events, _wake) = plain(dir.path());
    let bad = PushKey {
        p256dh: "not a key".to_string(),
        auth: data_encoding::BASE64URL_NOPAD.encode(&PHONE_AUTH),
    };
    let refused = register_as(&state, &service, &ALL, "token", Some(bad))
        .await
        .expect_err("refused");
    assert_eq!(refused.code, uniji_protocol::error_code::INVALID_PARAMS);
}

const WRITE_MAIN: StubAsk = StubAsk::Permission("Write src/main.rs");
const WRITE_LIB: StubAsk = StubAsk::Permission("Write src/lib.rs");
const WHICH_STORE: StubAsk = StubAsk::Question("Which store?");

/// Long enough that a second ask is raised before the first's push is due.
const BOTH_ASKED: Duration = Duration::from_secs(2);

async fn asked(events: &mut broadcast::Receiver<SequencedEvent>) -> Event {
    tokio::time::timeout(SOON, async {
        loop {
            let event = events
                .recv()
                .await
                .expect("the daemon is still publishing")
                .event;
            if matches!(
                event,
                Event::PermissionRequested(_) | Event::ElicitationRequested(_)
            ) {
                return event;
            }
        }
    })
    .await
    .expect("the agent asks")
}

/// A session whose agent raised the first of `asks`, and raises the rest once told to.
struct Asking {
    _dir: tempfile::TempDir,
    service: PushService,
    state: Arc<SharedState>,
    events: broadcast::Receiver<SequencedEvent>,
    next: Gate,
    first: Event,
}

impl Asking {
    async fn start(asks: &'static [StubAsk], hold: Duration) -> Self {
        let dir = temp();
        let service = PushService::start().await;
        let next = Gate::closed();
        let (state, mut events) = harness_pushing(
            dir.path(),
            vec![(
                "stub".to_string(),
                sequenced_asking_stub_runner("acp", asks, next.clone()),
            )],
            Timings { hold, ..QUICK },
        );
        register_keyed(&state, &service).await;
        let session = new_session(&state).await;
        tokio::spawn({
            let state = state.clone();
            async move { prompt(&state, &session).await }
        });
        let first = asked(&mut events).await;
        Self {
            _dir: dir,
            service,
            state,
            events,
            next,
            first,
        }
    }

    async fn raise_next(&mut self) -> Event {
        self.next.open();
        asked(&mut self.events).await
    }
}

/// Registers a phone whose pushes [`body_of`] opens.
pub(crate) async fn register_keyed(state: &Arc<SharedState>, service: &PushService) {
    register_as(
        state,
        service,
        &[PushEvent::NeedsUser],
        "keyed",
        Some(phone::key(&PHONE_PRIVATE, &PHONE_AUTH)),
    )
    .await
    .expect("registered");
}

pub(crate) fn body_of(push: &Value) -> String {
    detail_of(push)["body"]
        .as_str()
        .expect("a body")
        .to_string()
}

fn detail_of(push: &Value) -> Value {
    let ciphertext = push["ciphertext"].as_str().expect("a ciphertext");
    let plaintext =
        phone::decrypt(ciphertext, &PHONE_PRIVATE, &PHONE_AUTH).expect("sealed to the phone");
    serde_json::from_slice(&plaintext).expect("JSON")
}

fn permission_id(asked: Event) -> String {
    match asked {
        Event::PermissionRequested(params) => params.permission_id,
        other => panic!("a permission, got {other:?}"),
    }
}

/// The `body` of the one push a session's `asks` send, all of them raised before it is due.
async fn pushed_body(asks: &'static [StubAsk]) -> String {
    body_of(&pushed(asks).await)
}

async fn pushed(asks: &'static [StubAsk]) -> Value {
    let mut asking = Asking::start(asks, BOTH_ASKED).await;
    for _ in 1..asks.len() {
        asking.raise_next().await;
    }
    assert_eq!(
        asking.service.events(),
        Vec::<String>::new(),
        "pushed too early"
    );
    asking.service.until_pushed(1).await;
    asking.service.pushes().remove(0)
}

#[tokio::test]
async fn a_question_pushes_its_message() {
    assert_eq!(pushed_body(&[WHICH_STORE]).await, "Which store?");
}

#[tokio::test]
async fn a_question_with_no_message_pushes_its_first_propertys_title() {
    assert_eq!(pushed_body(&[StubAsk::Question("")]).await, "Store");
}

#[tokio::test]
async fn a_question_raised_before_a_permission_pushes_the_questions_words() {
    const ASKS: &[StubAsk] = &[WHICH_STORE, WRITE_MAIN];
    assert_eq!(pushed_body(ASKS).await, "Which store?");
}

#[tokio::test]
async fn a_permission_raised_before_a_question_pushes_the_permissions_words() {
    const ASKS: &[StubAsk] = &[WRITE_MAIN, WHICH_STORE];
    assert_eq!(pushed_body(ASKS).await, "Write src/main.rs");
}

#[tokio::test]
async fn an_ask_raised_behind_one_pushes_only_once_it_is_the_oldest() {
    let mut asking = Asking::start(&[WRITE_MAIN, WRITE_LIB], QUICK.hold).await;
    asking.service.until_pushed(1).await;
    asking.raise_next().await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(asking.service.events(), ["needsUser"]);

    allow(&asking.state, permission_id(asking.first)).await;
    asking.service.until_pushed(2).await;
    tokio::time::sleep(NEVER).await;

    let bodies: Vec<String> = asking.service.pushes().iter().map(body_of).collect();
    assert_eq!(bodies, ["Write src/main.rs", "Write src/lib.rs"]);
}

#[tokio::test]
async fn two_permissions_answered_within_the_hold_send_nothing() {
    let mut asking = Asking::start(&[WRITE_MAIN, WRITE_LIB], BOTH_ASKED).await;
    let second = permission_id(asking.raise_next().await);
    allow(&asking.state, permission_id(asking.first)).await;
    allow(&asking.state, second).await;
    tokio::time::sleep(BOTH_ASKED + NEVER).await;
    assert_eq!(asking.service.events(), Vec::<String>::new());
}

#[tokio::test]
async fn an_idle_sessions_next_background_ask_pushes_once_it_is_the_oldest() {
    let dir = temp();
    let service = PushService::start().await;
    let (state, mut events, wake) = plain(dir.path());
    register_keyed(&state, &service).await;
    let session = new_session(&state).await;
    let acp = acp_session_id(&state, &session).await;

    wake.ask_permission_titled(&acp, "first").expect("asks");
    let first = permission_asked(&mut events).await;
    service.until_pushed(1).await;
    wake.ask_permission_titled(&acp, "second").expect("asks");
    permission_asked(&mut events).await;
    tokio::time::sleep(NEVER).await;
    assert_eq!(service.events(), ["needsUser"]);

    allow(&state, first).await;
    service.until_pushed(2).await;
    let bodies: Vec<String> = service.pushes().iter().map(body_of).collect();
    assert_eq!(bodies, ["first", "second"]);
    for push in service.pushes() {
        let detail = detail_of(&push);
        assert_eq!(detail["ask"], json!({}), "{detail}");
        assert!(detail.get("takesPrompt").is_none(), "{detail}");
    }
}

#[tokio::test]
async fn a_command_permission_pushes_its_command_and_says_it_nowhere_else() {
    const ASK: StubAsk = StubAsk::Call(
        "Run command",
        ToolKind::Execute,
        r#"{"command": "git status", "description": "Show the tree"}"#,
    );
    let asking = Asking::start(&[ASK], QUICK.hold).await;
    asking.service.until_pushed(1).await;

    let push = &asking.service.pushes()[0];
    assert!(!push.to_string().contains("git status"), "{push}");
    let detail = detail_of(push);
    assert_eq!(detail["body"], "git status");
    assert_eq!(detail["ask"]["command"], "git status");
    let Event::PermissionRequested(params) = &asking.first else {
        panic!("a permission, got {:?}", asking.first);
    };
    assert_eq!(detail["ask"]["permissionId"], params.permission_id.as_str());
    let wire = serde_json::to_string(params).expect("JSON");
    assert!(!wire.contains("git status"), "{wire}");
}

/// The `ask` and `body` of the push a call's permission sends.
async fn pushed_call(asks: &'static [StubAsk]) -> (Value, String) {
    let push = pushed(asks).await;
    (detail_of(&push)["ask"].clone(), body_of(&push))
}

#[tokio::test]
async fn a_request_with_no_command_string_pushes_its_title_and_an_empty_ask() {
    const MISSING: &[StubAsk] = &[StubAsk::Call("Run command", ToolKind::Execute, "{}")];
    const ARRAY: &[StubAsk] = &[StubAsk::Call(
        "Run command",
        ToolKind::Execute,
        r#"{"command": ["git", "status"]}"#,
    )];
    for asks in [MISSING, ARRAY] {
        let titled = (json!({}), "Run command".to_string());
        assert_eq!(pushed_call(asks).await, titled, "{asks:?}");
    }
}

#[tokio::test]
async fn a_call_that_is_no_shells_pushes_an_empty_ask() {
    const EDIT: &[StubAsk] = &[StubAsk::Call(
        "Write a.rs",
        ToolKind::Edit,
        r#"{"command": "create", "path": "a.rs"}"#,
    )];
    assert_eq!(
        pushed_call(EDIT).await,
        (json!({}), "Write a.rs".to_string())
    );
}

#[tokio::test]
async fn a_request_for_more_than_its_command_pushes_an_empty_ask() {
    const NETWORK: &[StubAsk] = &[StubAsk::Call(
        "https network access to example.com",
        ToolKind::Execute,
        r#"{"command": "git status", "url": "https://example.com"}"#,
    )];
    const SOCKS: &[StubAsk] = &[StubAsk::Call(
        "socks5Tcp network access to example.com",
        ToolKind::Execute,
        r#"{"command": "git status"}"#,
    )];
    const UNSANDBOXED: &[StubAsk] = &[StubAsk::Call(
        "git status",
        ToolKind::Execute,
        r#"{"command": "git status", "dangerouslyDisableSandbox": true}"#,
    )];
    for asks in [NETWORK, SOCKS, UNSANDBOXED] {
        assert_eq!(pushed_call(asks).await.0, json!({}), "{asks:?}");
    }
}
