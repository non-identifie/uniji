//! A stub agent that forks, and one that announces cursors and forks at them.

use super::*;

/// The session a `session/fork` named, and its `_meta`.
pub type Forked = (String, Option<Meta>);

/// What a [`ForkLog::with_cursors`] agent last reported in each session, and the cursors it
/// was asked to fork at.
#[derive(Clone, Debug, Default)]
pub(super) struct CursorStub {
    announces: bool,
    revokes: bool,
    last: Arc<std::sync::Mutex<HashMap<String, CursorAnchor>>>,
    forked_at: Arc<std::sync::Mutex<Vec<(String, String)>>>,
    next: Arc<AtomicU64>,
}

impl CursorStub {
    /// The cursor before a prompt of `session_id`, none before its first or a `no cursor` one.
    fn before_prompt(&self, session_id: &str, prompt: &[ContentBlock]) -> Option<SessionUpdate> {
        let unannounced =
            matches!(prompt, [ContentBlock::Text(block)] if block.text == "no cursor");
        if !self.announces || unannounced {
            return None;
        }
        let anchor = self
            .last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(session_id)
            .cloned()?;
        let n = self.next.fetch_add(1, Ordering::SeqCst) + 1;
        Some(SessionUpdate::CursorUpdate(
            CursorUpdate::new(format!("c-{n}"))
                .capabilities(CursorCapabilities::new().fork(CursorForkCapabilities::new()))
                .anchor(anchor),
        ))
    }

    fn reported(&self, session_id: &str, anchor: CursorAnchor) {
        self.last
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(session_id.to_owned(), anchor);
    }
}

/// The modes a [`ForkLog::with_modes`] agent declares, and the ones it was set to.
#[derive(Clone, Debug, Default)]
pub(super) struct ModeStub {
    declared: Option<(&'static str, &'static [&'static str])>,
    refuses: bool,
    set: Arc<std::sync::Mutex<Vec<(String, String)>>>,
}

impl ModeStub {
    fn state(&self) -> Option<SessionModeState> {
        let (current, ids) = self.declared?;
        let modes = ids.iter().map(|id| SessionMode::new(*id, *id)).collect();
        Some(SessionModeState::new(current, modes))
    }
}

/// The ACP session a prompt was sent to, and the prompt's text blocks.
type PromptTaken = (String, Vec<String>);

/// Every `session/fork` a [`forking_stub_runner`] answered: the session it
/// forked and the `_meta` it carried. Also what it was asked to close, how
/// many sessions it created, and the gate a `hold` prompt waits on.
#[derive(Clone, Debug)]
pub struct ForkLog {
    pub(super) forks: Arc<std::sync::Mutex<Vec<Forked>>>,
    pub(super) closed: Arc<std::sync::Mutex<Vec<String>>>,
    pub(super) created: Arc<AtomicU64>,
    pub(super) cancelled: Gate,
    pub(super) released: Gate,
    pub(super) refuses: bool,
    pub(super) reply: &'static str,
    pub(super) cursors: CursorStub,
    pub(super) modes: ModeStub,
    pub(super) models: Option<ConfigOptionsStub>,
    pub(super) prompts: Arc<std::sync::Mutex<Vec<PromptTaken>>>,
    pub(super) setups: SetupLog,
    pub(super) system_prompts: SystemPromptLog,
}

impl Default for ForkLog {
    fn default() -> Self {
        Self {
            system_prompts: SystemPromptLog::default(),
            setups: SetupLog::default(),
            forks: Arc::default(),
            closed: Arc::default(),
            created: Arc::default(),
            cancelled: Gate::closed(),
            released: Gate::closed(),
            refuses: false,
            reply: "answered",
            cursors: CursorStub::default(),
            modes: ModeStub::default(),
            models: None,
            prompts: Arc::default(),
        }
    }
}

impl ForkLog {
    /// A log whose agent forks every session it is asked to.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// A log whose agent offers and records `systemPrompt` through `system_prompts`.
    #[must_use]
    pub fn with_system_prompts(system_prompts: SystemPromptLog) -> Self {
        Self {
            system_prompts,
            ..Self::default()
        }
    }

    /// Each fork asked for: the source's ACP session id and the request's `_meta`.
    #[must_use]
    pub fn forks(&self) -> Vec<Forked> {
        self.forks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The ACP sessions closed, in arrival order.
    #[must_use]
    pub fn closed(&self) -> Vec<String> {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A log whose agent answers each prompt with `reply`.
    #[must_use]
    pub fn replying(reply: &'static str) -> Self {
        Self {
            reply,
            ..Self::default()
        }
    }

    /// A log whose agent refuses every `session/fork`.
    #[must_use]
    pub fn refusing() -> Self {
        Self {
            refuses: true,
            ..Self::default()
        }
    }

    /// A log whose agent announces a cursor `c-<n>` before each prompt but a session's first,
    /// and forks at one.
    #[must_use]
    pub fn with_cursors() -> Self {
        Self {
            cursors: CursorStub {
                announces: true,
                ..CursorStub::default()
            },
            ..Self::default()
        }
    }

    /// A [`Self::with_cursors`] log whose agent takes back the fork at `c-1` as it ends the turn
    /// after the one the cursor came with.
    #[must_use]
    pub fn revoking() -> Self {
        let mut log = Self::with_cursors();
        log.cursors.revokes = true;
        log
    }

    /// A log whose agent starts every session, a fork included, in `current` among `modes`.
    #[must_use]
    pub fn with_modes(current: &'static str, modes: &'static [&'static str]) -> Self {
        Self {
            modes: ModeStub {
                declared: Some((current, modes)),
                ..ModeStub::default()
            },
            ..Self::default()
        }
    }

    /// The same log, whose agent refuses every `session/set_mode`.
    #[must_use]
    pub fn refusing_modes(mut self) -> Self {
        self.modes.refuses = true;
        self
    }

    /// A log whose agent declares a model, `standard` to start with.
    #[must_use]
    pub fn with_models() -> Self {
        Self {
            models: Some(ConfigOptionsStub::declaring(&CONFIG_MODELS)),
            ..Self::default()
        }
    }

    fn created_as(&self, session_id: String, request: &NewSessionRequest) -> NewSessionResponse {
        self.setups.record_new(request);
        self.system_prompts
            .record("session/new", request.system_prompt.as_ref());
        self.created.fetch_add(1, Ordering::SeqCst);
        let options = self.models.as_ref().map(|stub| stub.declare(&session_id));
        NewSessionResponse::new(session_id)
            .modes(self.modes.state())
            .config_options(options)
    }

    fn answer_set(
        &self,
        request: &SetSessionConfigOptionRequest,
    ) -> Result<SetSessionConfigOptionResponse, agent_client_protocol::Error> {
        self.models
            .as_ref()
            .ok_or_else(agent_client_protocol::Error::method_not_found)?
            .answer_set(request)
    }

    /// Each `session/set_mode` answered: the ACP session and the mode.
    #[must_use]
    pub fn modes_set(&self) -> Vec<(String, String)> {
        self.modes
            .set
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Every prompt taken, oldest first.
    #[must_use]
    pub fn prompts(&self) -> Vec<PromptTaken> {
        self.prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn record_prompt(&self, request: &PromptRequest) {
        let texts = request.prompt.iter().filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text.clone()),
            _ => None,
        });
        self.prompts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((request.session_id.to_string(), texts.collect()));
    }

    /// Each `session/fork` asked for at a cursor: the ACP session and the cursor.
    #[must_use]
    pub fn forked_at(&self) -> Vec<(String, String)> {
        self.cursors
            .forked_at
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Lets a `hold until released` turn end once it has been cancelled.
    pub fn release_held(&self) {
        self.released.open();
    }

    /// `session/new` requests answered.
    #[must_use]
    pub fn created(&self) -> u64 {
        self.created.load(Ordering::SeqCst)
    }

    fn record_close(&self, session_id: String) {
        self.closed
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(session_id);
    }

    fn record(&self, request: &ForkSessionRequest) {
        let session_id = request.session_id.to_string();
        if let Some(cursor) = &request.cursor_id {
            self.cursors
                .forked_at
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .push((session_id.clone(), cursor.to_string()));
        }
        self.forks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((session_id, request.meta.clone()));
    }
}

/// An agent named `name` advertising `sessionCapabilities.fork` and `close`,
/// answering each prompt with one agent message stamped `am-<n>`, except a
/// `hold` prompt, which runs until `session/cancel`, a `hold in a tool` one, which reports a
/// tool call first, an `ask first` one, which asks permission before it ends, and a
/// `hold until released` one, which also waits for [`ForkLog::release_held`].
pub(crate) fn forking_stub_agent(
    id_prefix: &'static str,
    name: String,
    log: ForkLog,
) -> impl ConnectTo<Client> + use<> {
    let next_session = Arc::new(AtomicU64::new(1));
    let next_message = Arc::new(AtomicU64::new(1));
    Agent.v1().name("forking-stub-agent").on_receive_dispatch(
        async move |dispatch: v1::Dispatch, connection: v1::ConnectionTo<Client>| {
            let connection = connection.into_raw();
            let log = log.clone();
            let name = name.clone();
            let next_session = next_session.clone();
            let next_message = next_message.clone();
            MatchDispatch::new(dispatch.into_raw())
                .if_request(async |request: InitializeRequest, responder| {
                    responder.respond(
                        InitializeResponse::new(request.protocol_version)
                            .agent_info(Implementation::new(name, "0.0.0"))
                            .agent_capabilities(
                                AgentCapabilities::new()
                                    .mcp_capabilities(
                                        McpCapabilities::new().http(log.setups.takes_http),
                                    )
                                    .session_capabilities(
                                        log.offering(
                                            SessionCapabilities::new()
                                                .fork(SessionForkCapabilities::new())
                                                .close(SessionCloseCapabilities::new()),
                                        ),
                                    ),
                            ),
                    )
                })
                .await
                .if_request(async |request: NewSessionRequest, responder| {
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(log.created_as(format!("{id_prefix}-{n}"), &request))
                })
                .await
                .if_request(async |request: CloseSessionRequest, responder| {
                    log.record_close(request.session_id.to_string());
                    responder.respond(CloseSessionResponse::new())
                })
                .await
                .if_notification(async |_notification: CancelNotification| {
                    log.cancelled.open();
                    Ok(())
                })
                .await
                .if_request(async |request: ForkSessionRequest, responder| {
                    log.setups.record_fork(&request);
                    log.system_prompts
                        .record("session/fork", request.system_prompt.as_ref());
                    log.record(&request);
                    if log.refuses {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::internal_error(),
                        ));
                    }
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(
                        ForkSessionResponse::new(format!("{id_prefix}-{n}"))
                            .modes(log.modes.state()),
                    )
                })
                .await
                .if_request(async |request: SetSessionConfigOptionRequest, responder| {
                    responder.respond_with_result(log.answer_set(&request))
                })
                .await
                .if_request(async |request: SetSessionModeRequest, responder| {
                    if log.modes.refuses {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::internal_error(),
                        ));
                    }
                    log.modes
                        .set
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((request.session_id.to_string(), request.mode_id.to_string()));
                    responder.respond(SetSessionModeResponse::new())
                })
                .await
                .if_request(async |request: PromptRequest, responder| {
                    log.record_prompt(&request);
                    answer_forking_prompt(request, responder, &connection, &log, &next_message)
                })
                .await
                .if_response_to::<RequestPermissionRequest, _>(async |result, router| {
                    router.route_with_result(result)
                })
                .await
                .otherwise_ignore()
        },
        agent_client_protocol::on_receive_dispatch!(),
    )
}

fn answer_forking_prompt(
    request: PromptRequest,
    responder: agent_client_protocol::Responder<PromptResponse>,
    connection: &ConnectionTo<Client>,
    log: &ForkLog,
    next_message: &AtomicU64,
) -> Result<(), agent_client_protocol::Error> {
    let session_id = request.session_id.to_string();
    if let Some(cursor) = log.cursors.before_prompt(&session_id, &request.prompt) {
        connection
            .send_notification(SessionNotification::new(request.session_id.clone(), cursor))?;
    }
    if matches!(request.prompt.as_slice(), [ContentBlock::Text(block)] if block.text == "ask first")
    {
        let peer = connection.clone();
        connection.spawn(async move {
            let asked = RequestPermissionRequest::new(
                request.session_id,
                ToolCallUpdate::new("asked", ToolCallUpdateFields::new().title("Write a file")),
                vec![PermissionOption::new(
                    "allow",
                    "Allow",
                    PermissionOptionKind::AllowOnce,
                )],
            );
            peer.send_request(asked).block_task().await?;
            responder.respond(PromptResponse::new(StopReason::EndTurn))
        })?;
        return Ok(());
    }
    let held = match request.prompt.as_slice() {
        [ContentBlock::Text(block)] if block.text == "hold" => Some(None),
        [ContentBlock::Text(block)] if block.text == "hold in a tool" => {
            let call = format!("t-{}", next_message.fetch_add(1, Ordering::SeqCst));
            connection.send_notification(SessionNotification::new(
                request.session_id.clone(),
                SessionUpdate::ToolCall(ToolCall::new(call.clone(), "Run")),
            ))?;
            log.cursors.reported(
                &session_id,
                CursorAnchor::ToolCall(CursorToolCallAnchor::new(
                    call,
                    CursorAnchorPosition::After,
                )),
            );
            Some(None)
        }
        [ContentBlock::Text(block)] if block.text == "hold until released" => {
            Some(Some(log.released.clone()))
        }
        _ => None,
    };
    if let Some(released) = held {
        let cancelled = log.cancelled.clone();
        connection.spawn(async move {
            cancelled.wait().await;
            if let Some(released) = released {
                released.wait().await;
            }
            responder.respond(PromptResponse::new(StopReason::Cancelled))
        })?;
        return Ok(());
    }
    let n = next_message.fetch_add(1, Ordering::SeqCst);
    log.cursors.reported(
        &session_id,
        CursorAnchor::AgentMessage(CursorMessageAnchor::new(
            format!("am-{n}"),
            CursorAnchorPosition::After,
        )),
    );
    if log.cursors.revokes && log.cursors.next.load(Ordering::SeqCst) == 2 {
        connection.send_notification(SessionNotification::new(
            request.session_id.clone(),
            SessionUpdate::CursorUpdate(
                CursorUpdate::new("c-1").capabilities(CursorCapabilities::new()),
            ),
        ))?;
    }
    connection.send_notification(SessionNotification::new(
        request.session_id,
        SessionUpdate::AgentMessageChunk(
            ContentChunk::new(log.reply.into()).message_id(MessageId::new(format!("am-{n}"))),
        ),
    ))?;
    responder.respond(PromptResponse::new(StopReason::EndTurn))
}

/// A runner whose agent advertises `session/fork` and reports itself as `name`,
/// recording each fork in `log`.
pub fn forking_stub_runner(id_prefix: &'static str, name: String, log: ForkLog) -> AdapterRunner {
    agent_runner(move || forking_stub_agent(id_prefix, name.clone(), log.clone()))
}
