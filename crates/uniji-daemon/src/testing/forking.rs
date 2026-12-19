//! A stub agent that forks, and one that announces cursors and rewinds at them.

use super::*;

/// The session a `session/fork` named, and its `_meta`.
pub type Forked = (String, Option<Meta>);

/// What a [`ForkLog::with_cursors`] agent last reported in each session, and the rewinds it
/// was asked for.
#[derive(Clone, Debug, Default)]
pub(super) struct CursorStub {
    announces: bool,
    refuses: bool,
    revokes: bool,
    last: Arc<std::sync::Mutex<HashMap<String, CursorAnchor>>>,
    rewinds: Arc<std::sync::Mutex<Vec<(String, String)>>>,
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
                .capabilities(
                    CursorCapabilities::new()
                        .fork(CursorForkCapabilities::new())
                        .rewind(CursorRewindCapabilities::new()),
                )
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
    pub(super) cursors: CursorStub,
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
            cursors: CursorStub::default(),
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

    /// A log whose agent refuses every `session/fork`.
    #[must_use]
    pub fn refusing() -> Self {
        Self {
            refuses: true,
            ..Self::default()
        }
    }

    /// A log whose agent announces a cursor `c-<n>` before each prompt but a session's first,
    /// and serves `session/rewind` at one.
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

    /// [`Self::with_cursors`], whose agent refuses every `session/rewind`.
    #[must_use]
    pub fn refusing_rewinds() -> Self {
        let mut log = Self::with_cursors();
        log.cursors.refuses = true;
        log
    }

    /// A [`Self::with_cursors`] log whose agent takes back the rewind of `c-1` as it ends the turn
    /// after the one the cursor came with.
    #[must_use]
    pub fn revoking() -> Self {
        let mut log = Self::with_cursors();
        log.cursors.revokes = true;
        log
    }

    /// Each `session/rewind` asked for: the ACP session and the cursor.
    #[must_use]
    pub fn rewinds(&self) -> Vec<(String, String)> {
        self.cursors
            .rewinds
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

    fn record(&self, session_id: String, meta: Option<Meta>) {
        self.forks
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((session_id, meta));
    }
}

/// An agent named `name` advertising `sessionCapabilities.fork` and `close`,
/// answering each prompt with one agent message stamped `am-<n>`, except a
/// `hold` prompt, which runs until `session/cancel`, a `hold in a tool` one, which reports a
/// tool call first, and a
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
                    log.setups.record_new(&request);
                    log.system_prompts
                        .record("session/new", request.system_prompt.as_ref());
                    log.created.fetch_add(1, Ordering::SeqCst);
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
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
                    log.record(request.session_id.to_string(), request.meta);
                    if log.refuses {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::internal_error(),
                        ));
                    }
                    let n = next_session.fetch_add(1, Ordering::SeqCst);
                    responder.respond(ForkSessionResponse::new(format!("{id_prefix}-{n}")))
                })
                .await
                .if_request(async |request: RewindSessionRequest, responder| {
                    let session_id = request.session_id.to_string();
                    let cursor_id = request.cursor_id.to_string();
                    log.cursors
                        .rewinds
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push((session_id, cursor_id));
                    if log.cursors.refuses {
                        return responder.respond_with_result(Err(
                            agent_client_protocol::Error::internal_error(),
                        ));
                    }
                    connection.send_notification(SessionNotification::new(
                        request.session_id,
                        SessionUpdate::SessionRewound(SessionRewound::new(request.cursor_id)),
                    ))?;
                    responder.respond(RewindSessionResponse::new())
                })
                .await
                .if_request(async |request: PromptRequest, responder| {
                    answer_forking_prompt(request, responder, &connection, &log, &next_message)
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
            ContentChunk::new("answered".into()).message_id(MessageId::new(format!("am-{n}"))),
        ),
    ))?;
    responder.respond(PromptResponse::new(StopReason::EndTurn))
}

/// A runner whose agent advertises `session/fork` and reports itself as `name`,
/// recording each fork in `log`.
pub fn forking_stub_runner(id_prefix: &'static str, name: String, log: ForkLog) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        let log = log.clone();
        let name = name.clone();
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                forking_stub_agent(id_prefix, name, log),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}
