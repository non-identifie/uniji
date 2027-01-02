//! A stub agent that asks several things in one turn, in the order a test names.

use super::*;

/// One ask of a [`sequenced_asking_stub_runner`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StubAsk {
    /// A permission under this title.
    Permission(&'static str),
    /// A permission as claude-agent-acp asks it: the call is announced with this kind, and the
    /// request names its title and `rawInput` alone.
    Call(&'static str, ToolKind, &'static str),
    /// [`ElicitationShape::Claude`]'s form under this message.
    Question(&'static str),
}

/// A runner whose agent raises `asks` in each turn, every one after the first once `next` is
/// open, and holds them all unanswered.
pub fn sequenced_asking_stub_runner(
    id_prefix: &'static str,
    asks: &'static [StubAsk],
    next: Gate,
) -> AdapterRunner {
    agent_runner(move || sequenced_asking_agent(id_prefix, asks, next.clone()))
}

fn sequenced_asking_agent(
    id_prefix: &'static str,
    asks: &'static [StubAsk],
    next: Gate,
) -> impl ConnectTo<Client> + use<> {
    let next_session = AtomicU64::new(1);
    Agent
        .v1()
        .name("sequenced-asking-stub-agent")
        .on_receive_dispatch(
            async move |dispatch: v1::Dispatch, connection: v1::ConnectionTo<Client>| {
                let connection = connection.into_raw();
                let next = next.clone();
                MatchDispatch::new(dispatch.into_raw())
                    .if_request(async |request: InitializeRequest, responder| {
                        responder.respond(InitializeResponse::new(request.protocol_version))
                    })
                    .await
                    .if_request(async |_request: NewSessionRequest, responder| {
                        let n = next_session.fetch_add(1, Ordering::SeqCst);
                        responder.respond(NewSessionResponse::new(format!("{id_prefix}-{n}")))
                    })
                    .await
                    .if_request(async |request: PromptRequest, responder| {
                        let peer = connection.clone();
                        connection.spawn(async move {
                            // Dropping a sent request cancels it, so each is kept while the turn is.
                            let mut permissions = Vec::new();
                            let mut questions = Vec::new();
                            for (n, ask) in asks.iter().enumerate() {
                                if n > 0 {
                                    next.wait().await;
                                }
                                let session = request.session_id.clone();
                                match *ask {
                                    StubAsk::Permission(title) => permissions.push(
                                        peer.send_request(RequestPermissionRequest::new(
                                            session,
                                            ToolCallUpdate::new(
                                                ToolCallId::new(format!("{PROPOSED_CALL_ID}-{n}")),
                                                ToolCallUpdateFields::new()
                                                    .title(title.to_string())
                                                    .kind(ToolKind::Edit),
                                            ),
                                            asking_options(),
                                        )),
                                    ),
                                    StubAsk::Call(title, kind, input) => {
                                        let id = ToolCallId::new(format!("{PROPOSED_CALL_ID}-{n}"));
                                        let input: serde_json::Value = serde_json::from_str(input)
                                            .map_err(
                                                agent_client_protocol::Error::into_internal_error,
                                            )?;
                                        peer.send_notification(SessionNotification::new(
                                            session.clone(),
                                            SessionUpdate::ToolCall(
                                                ToolCall::new(id.clone(), title).kind(kind),
                                            ),
                                        ))?;
                                        permissions.push(
                                            peer.send_request(RequestPermissionRequest::new(
                                                session,
                                                ToolCallUpdate::new(
                                                    id,
                                                    ToolCallUpdateFields::new()
                                                        .title(title.to_string())
                                                        .raw_input(input),
                                                ),
                                                asking_options(),
                                            )),
                                        );
                                    }
                                    StubAsk::Question(message) => {
                                        questions.push(peer.send_request(
                                            CreateElicitationRequest::new(
                                                ElicitationFormMode::new(
                                                    ElicitationSessionScope::new(session),
                                                    claude_form(),
                                                ),
                                                message,
                                            ),
                                        ));
                                    }
                                }
                            }
                            std::future::pending::<()>().await;
                            responder.respond(PromptResponse::new(StopReason::EndTurn))
                        })
                    })
                    .await
                    .otherwise_ignore()
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
}
