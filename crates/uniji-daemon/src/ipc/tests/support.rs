//! Helpers the `ipc` tests share: a stub-backed state, a line driver and the handshake.

use super::*;

pub(super) fn test_state() -> Arc<SharedState> {
    let (state, _events) = harness(vec![(
        "stub".to_string(),
        plain_stub_runner("stub-session", None),
    )]);
    state
}

pub(super) fn request(id: i64, method: &str, params: Value) -> String {
    serde_json::to_string(&Envelope::request(id, method, params)).expect("serializes")
}

/// A connection to the daemon, opened by the first line sent on it.
pub(super) type Promoted = Wire;

/// Sends `line` on the connection and returns its reply, or `None` for a notification.
pub(super) async fn handle_line(
    line: &str,
    promoted: &mut Option<Promoted>,
    state: &Arc<SharedState>,
) -> Option<Envelope> {
    let wire = match promoted {
        Some(wire) => wire,
        None => promoted.insert(Wire::raw(state)),
    };
    wire.send_raw(line).await;
    let id = match serde_json::from_str::<Envelope>(line) {
        Ok(Envelope::Request { id, .. }) => serde_json::to_value(id).expect("encodes"),
        Ok(_) => {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            return None;
        }
        Err(_) => Value::Null,
    };
    let is_reply = |frame: &Value| frame.get("method").is_none() && frame["id"] == id;
    let frames = wire
        .read_until("the reply", |frames| frames.iter().any(is_reply))
        .await;
    let reply = frames.into_iter().find(is_reply)?;
    Some(serde_json::from_value(reply).expect("an envelope"))
}

/// [`handle_line`] for a request built from `method_name` and `params`, answered as a
/// result or an error.
pub(super) async fn dispatch(
    method_name: &str,
    params: Value,
    promoted: &mut Option<Promoted>,
    state: &Arc<SharedState>,
) -> Result<Value, RpcError> {
    static NEXT_ID: AtomicU64 = AtomicU64::new(1000);
    let id = i64::try_from(NEXT_ID.fetch_add(1, Ordering::Relaxed)).expect("fits");
    let line = request(id, method_name, params);
    match handle_line(&line, promoted, state).await {
        Some(Envelope::Response {
            payload: ResponsePayload::Result(result),
            ..
        }) => Ok(result),
        Some(Envelope::Response {
            payload: ResponsePayload::Error(error),
            ..
        }) => Err(error),
        other => panic!("expected a response, got {other:?}"),
    }
}

pub(super) fn error_of(envelope: &Envelope) -> &RpcError {
    match envelope {
        Envelope::Response {
            payload: ResponsePayload::Error(error),
            ..
        } => error,
        other => panic!("expected an error response, got {other:?}"),
    }
}

pub(super) fn is_result(envelope: &Envelope) -> bool {
    matches!(
        envelope,
        Envelope::Response {
            payload: ResponsePayload::Result(_),
            ..
        }
    )
}

pub(super) fn initialize_params(profile: Profile) -> Value {
    serde_json::to_value(uniji_protocol::daemon::initialize_as(
        uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
        profile,
    ))
    .expect("serializes")
}

pub(super) async fn initialize(promoted: &mut Option<Promoted>, state: &Arc<SharedState>) {
    initialize_as(Profile::Client, promoted, state).await;
}

pub(super) async fn initialize_as(
    profile: Profile,
    promoted: &mut Option<Promoted>,
    state: &Arc<SharedState>,
) {
    let params = initialize_params(profile);
    handle_line(&request(1, method::INITIALIZE, params), promoted, state).await;
}

pub(super) fn result_of(envelope: &Envelope) -> &Value {
    match envelope {
        Envelope::Response {
            payload: uniji_protocol::ResponsePayload::Result(result),
            ..
        } => result,
        other => panic!("expected a result response, got {other:?}"),
    }
}

pub(super) async fn initialize_result_from(state: &Arc<SharedState>) -> InitializeResponse {
    let mut promoted = None;
    let result = dispatch(
        method::INITIALIZE,
        initialize_params(Profile::Client),
        &mut promoted,
        state,
    )
    .await
    .expect("the handshake succeeds");
    serde_json::from_value(result).expect("an initialize result")
}

pub(super) async fn initialize_result_for_test() -> InitializeResponse {
    let (state, _events) = crate::testing::harness(vec![(
        "claude".to_string(),
        crate::testing::failing_runner(),
    )]);
    initialize_result_from(&state).await
}

/// A client end of a served connection, reading one JSON frame per line.
pub(super) struct Wire {
    lines: tokio::io::Lines<tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
    write: tokio::io::WriteHalf<tokio::io::DuplexStream>,
}

impl Wire {
    pub(super) async fn open(state: &Arc<SharedState>) -> Self {
        let params =
            serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
                uniji_protocol::initialize::Implementation::new("test", "0.0.0"),
            ))
            .expect("encodes");
        Self::open_with(state, params).await
    }

    pub(super) async fn open_acp(state: &Arc<SharedState>) -> Self {
        let params = json!({"protocolVersion": 2, "info": {"name": "zed", "version": "0.0.0"}});
        Self::open_with(state, params).await
    }

    pub(super) fn raw(state: &Arc<SharedState>) -> Self {
        use tokio::io::AsyncBufReadExt as _;
        let (client, server) = tokio::io::duplex(1 << 20);
        let (server_read, server_write) = tokio::io::split(server);
        tokio::spawn(serve_connection(
            ByteLines::new(server_read),
            ByteSink(server_write),
            Arc::clone(state),
        ));
        let (read, write) = tokio::io::split(client);
        Self {
            lines: tokio::io::BufReader::new(read).lines(),
            write,
        }
    }

    pub(super) async fn open_with(state: &Arc<SharedState>, params: Value) -> Self {
        let mut wire = Self::raw(state);
        wire.send(
            json!({"jsonrpc": "2.0", "id": 1, "method": method::INITIALIZE, "params": params}),
        )
        .await;
        wire.read_until("the handshake reply", |frames| answers(frames, 1).is_some())
            .await;
        wire
    }

    pub(super) async fn send(&mut self, frame: Value) {
        self.send_raw(&frame.to_string()).await;
    }

    pub(super) async fn send_raw(&mut self, frame: &str) {
        use tokio::io::AsyncWriteExt as _;
        let line = format!("{frame}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    pub(super) async fn next_within(&mut self, wait: std::time::Duration) -> Option<Value> {
        let line = tokio::time::timeout(wait, self.lines.next_line())
            .await
            .ok()?
            .expect("reads")?;
        Some(serde_json::from_str(&line).expect("a JSON frame"))
    }

    pub(super) async fn read_until(
        &mut self,
        what: &str,
        done: impl Fn(&[Value]) -> bool,
    ) -> Vec<Value> {
        const DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
        let deadline = tokio::time::Instant::now() + DEADLINE;
        let mut frames = Vec::new();
        while !done(&frames) {
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            match self.next_within(left).await {
                Some(frame) => frames.push(frame),
                None => panic!("waited {DEADLINE:?} for {what}; got {frames:?}"),
            }
        }
        frames
    }

    /// Like `read_until`, then any extra frame that arrives within a quiet
    /// window, so the caller's assertion sees it.
    pub(super) async fn read_settled(
        &mut self,
        what: &str,
        done: impl Fn(&[Value]) -> bool,
    ) -> Vec<Value> {
        const QUIET: std::time::Duration = std::time::Duration::from_millis(300);
        let mut frames = self.read_until(what, done).await;
        while let Some(frame) = self.next_within(QUIET).await {
            frames.push(frame);
        }
        frames
    }

    pub(super) async fn expect_frames(&mut self, count: usize) -> Vec<Value> {
        self.read_settled(&format!("{count} frame(s)"), |frames| frames.len() >= count)
            .await
    }
}

pub(super) fn answers(frames: &[Value], id: u64) -> Option<usize> {
    frames.iter().position(|frame| frame["id"] == id)
}

pub(super) fn session_event_on_the_list(n: u64) -> Event {
    Event::SessionDeleted(uniji_protocol::session::SessionDeletedNotification {
        session_id: format!("s{n}"),
    })
}

pub(super) async fn ask(wire: &mut Wire, id: u64, name: &str, params: Value) -> Value {
    wire.send(json!({"jsonrpc": "2.0", "id": id, "method": name, "params": params}))
        .await;
    let frames = wire
        .read_until("the reply", |frames| answers(frames, id).is_some())
        .await;
    frames[answers(&frames, id).expect("answered")].clone()
}

pub(super) async fn heard(wire: &mut Wire, state: &Arc<SharedState>) -> Vec<String> {
    state.publish(session_event_on_the_list(1));
    state.publish(Event::SessionConfigChanged(
        uniji_protocol::session_options::SessionConfigChangedNotification {
            session_id: "stub:1:s".to_string(),
            config_options: Vec::new(),
        },
    ));
    state.publish(Event::Extension(uniji_protocol::event::ExtensionEvent {
        method: "server/on_no_topic",
        session_id: None,
        params: json!({}),
    }));
    wire.read_settled("the event on no topic", |frames| {
        frames
            .iter()
            .any(|frame| frame["method"] == "server/on_no_topic")
    })
    .await
    .iter()
    .map(|frame| frame["method"].as_str().expect("a push").to_string())
    .collect()
}

pub(super) fn entry_for(session_id: &str, transcript: Arc<Transcript>) -> SessionEntry {
    let _ = session_id;
    SessionEntry {
        last_prompt_at: None,
        label_origin: LabelOrigin::Ordinal,
        title_requests: crate::state::TitleRequests::default(),
        label: "Session 1".to_string(),
        label_n: 1,
        adapter: "stub".to_string(),
        generation: 1,
        created_at: 1,
        acp_session_id: None,
        cwd: None,
        repo: None,
        worktree: None,
        source_worktree: None,
        errored: false,
        prompt_tx: None,
        binding: Arc::new(Mutex::new(())),
        admission: Arc::default(),
        turn: None,
        transcript,
        last_activity_at: None,
        last_error: None,
        config: crate::config::SessionConfig::default(),
        config_handle: None,
        steer_handle: None,
        prompt_capabilities: None,
        forks: false,
        system_prompt: None,
        system_prompt_offer: None,
        client_setup: crate::client_setup::ClientSetup::default(),
        setup_offer: uniji_protocol::session::SetupOffer::default(),
        started_with_config: false,
        archived_at: None,
        usage: None,
        available_commands: Vec::new(),
        async_tasks: crate::air_tasks::AsyncTasks::default(),
        prompt_suggestions: crate::air_suggestions::Predicted::default(),
        agent_cursors: crate::agent_cursors::AgentCursors::default(),
        message_hops: 0,
        unread_since: None,
        pending_context_lost: None,
        pending_worktree_recut: None,
        pending_worktree_unrestored: None,
        mark: uniji_protocol::session::SessionMark::Unmarked,
        pending_archive: None,
        archive_arm: 0,
        attention: crate::attention::Attention::default(),
        finish_notice: None,
        notify: true,
        scripted: false,
        unattended: false,
        parent: None,
        origin: None,
        inherits_through: None,
        unfinished_turn: None,
    }
}

pub(super) fn stub_adapter() -> Vec<(String, crate::adapter::AdapterRunner)> {
    vec![("stub".to_string(), plain_stub_runner("stub-session", None))]
}

pub(super) fn session_list_event() -> Event {
    Event::SessionChanged(SessionChangedNotification {
        session: SessionInfo {
            id: "a".to_string(),
            title: "x".to_string(),
            cwd: None,
            updated_at: None,
            additional_directories: Vec::new(),
            archived: None,
            uniji: SessionInfoMeta {
                adapter: "default".to_string(),
                created_at: 0,
                state: Some(SessionState::Idle),
                last_error: None,
                headline: None,
                capabilities: SessionInfoCapabilities::default(),
                prompt_capabilities: Box::default(),
                archived_at: None,
                usage: None,
                account: None,
                settings: None,
                checkout: None,
                last_prompt_at: None,
                turn_started_at: None,
                agent_session_id: None,
                background: None,
                background_paused: None,
                unread_since: None,
                mark: uniji_protocol::session::SessionMark::Unmarked,
                needs_user: None,
                attention: None,
                pending_archive: None,
                unattended: false,
                parent: None,
                origin: None,
                subagent: false,
            },
            extensions: serde_json::Map::new(),
        },
    })
}

/// Polls until `session_id`'s turn is no longer running.
///
/// A real turn needs the *actual* end to have happened — the whole point
/// of driving one rather than hand-setting `last_error` — and `prompt`
/// returns as soon as the text is queued, well before the task driving
/// the session picks it up.
pub(super) async fn wait_for_turn_to_finish(state: &Arc<SharedState>, session_id: &str) {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let running = {
                let sessions = state.sessions.lock().await;
                sessions
                    .get(session_id)
                    .and_then(|entry| entry.turn.as_ref())
                    .is_some_and(TurnControl::is_running)
            };
            if !running {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the turn never finished");
}

/// Mints one session on the stub adapter and answers with its id.
///
/// A helper rather than repeated inline: four of the tests below need a
/// session on the session list and none of them is about how it got there.
pub(super) async fn mint(state: &Arc<SharedState>) -> String {
    mint_with(state, json!({})).await
}

pub(super) async fn mint_with(state: &Arc<SharedState>, params: Value) -> String {
    let mut promoted = None;
    initialize_as(Profile::Client, &mut promoted, state).await;
    let response = handle_line(
        &request(1, method::NEW_SESSION, params),
        &mut promoted,
        state,
    )
    .await
    .expect("answered");
    serde_json::from_value::<uniji_protocol::session::NewSessionResponse>(
        result_of(&response).clone(),
    )
    .expect("a session id")
    .session_id
    .to_string()
}
