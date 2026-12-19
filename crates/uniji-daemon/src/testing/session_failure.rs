//! A stub agent whose every turn reports a typed failure.

use std::sync::Arc;

use agent_client_protocol::util::MatchDispatch;
use agent_client_protocol::v1;
use agent_client_protocol::v1::schema::{
    ContentBlock, ContentChunk, InitializeRequest, InitializeResponse, NewSessionRequest,
    NewSessionResponse, PromptRequest, PromptResponse, SessionInfoUpdate, SessionNotification,
    SessionUpdate, StopReason,
};
use agent_client_protocol::{Agent, Client, ConnectTo};
use anyhow::Result;
use futures::future::BoxFuture;

use super::stub_meta;
use crate::acp::run_agent_connection;
use crate::adapter::{AdapterCtx, AdapterRunner};
use crate::proxy::TraceLog;

/// How a stub reports a typed failure: as a `session_info_update` before an
/// ordinary end, or as the `_meta` of the prompt response that ends the turn.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub enum FailureDelivery {
    /// A `session_info_update`, then an ordinary end.
    Update,
    /// The `_meta` of the prompt response.
    Response,
    /// An update between two idless text chunks of the same turn.
    BetweenChunks,
    /// The `_meta` of the prompt response, for a quota that says when it resets.
    QuotaResponse,
}

/// The `rate_limited` payload claude-agent-acp attaches, as it words it.
fn rate_limited_failure() -> serde_json::Value {
    serde_json::json!({"jetbrains": {"air": {"version": 1, "sessionFailure": {
        "id": "turn-1:error", "revision": 1, "category": "limit", "severity": "error",
        "title": "Claude is temporarily rate limited.", "reason": "rate_limit",
        "actions": ["retry"]
    }}}})
}

/// The `quota_exhausted` payload claude-agent-acp 0.118.0 attaches to a refused turn.
fn refused_quota_failure() -> serde_json::Value {
    serde_json::json!({"jetbrains": {"air": {"version": 1, "sessionFailure": {
        "id": "turn-1:error", "revision": 1, "category": "limit", "severity": "error",
        "title": "The Claude account has no available quota.",
        "resetsAt": "2026-12-12T02:10:00.000Z", "actions": []
    }}}})
}

/// A stub whose every turn reports the failure `delivery` names.
fn session_failure_stub_agent(delivery: FailureDelivery) -> impl ConnectTo<Client> + use<> {
    Agent
        .v1()
        .name("session-failure-stub-agent")
        .on_receive_dispatch(
            async move |dispatch: v1::Dispatch, cx: v1::ConnectionTo<Client>| {
                MatchDispatch::new(dispatch.into_raw())
                    .if_request(async |request: InitializeRequest, responder| {
                        responder.respond(InitializeResponse::new(request.protocol_version))
                    })
                    .await
                    .if_request(async |_request: NewSessionRequest, responder| {
                        responder.respond(NewSessionResponse::new("failing-1"))
                    })
                    .await
                    .if_request(async |request: PromptRequest, responder| {
                        let meta = stub_meta(match delivery {
                            FailureDelivery::QuotaResponse => refused_quota_failure(),
                            _ => rate_limited_failure(),
                        });
                        match delivery {
                            FailureDelivery::Update => {
                                cx.send_notification(SessionNotification::new(
                                    request.session_id,
                                    SessionUpdate::SessionInfoUpdate(
                                        SessionInfoUpdate::new().meta(meta),
                                    ),
                                ))?;
                                responder.respond(PromptResponse::new(StopReason::EndTurn))
                            }
                            FailureDelivery::Response | FailureDelivery::QuotaResponse => responder
                                .respond(PromptResponse::new(StopReason::EndTurn).meta(meta)),
                            FailureDelivery::BetweenChunks => {
                                let chunk = |text: &str| {
                                    SessionNotification::new(
                                        request.session_id.clone(),
                                        SessionUpdate::AgentMessageChunk(ContentChunk::new(
                                            ContentBlock::from(text),
                                        )),
                                    )
                                };
                                cx.send_notification(chunk("before"))?;
                                cx.send_notification(SessionNotification::new(
                                    request.session_id.clone(),
                                    SessionUpdate::SessionInfoUpdate(
                                        SessionInfoUpdate::new().meta(meta),
                                    ),
                                ))?;
                                cx.send_notification(chunk("after"))?;
                                responder.respond(PromptResponse::new(StopReason::EndTurn))
                            }
                        }
                    })
                    .await
                    .otherwise_ignore()
            },
            agent_client_protocol::on_receive_dispatch!(),
        )
}

/// A runner whose agent ends each turn with a limit failure, delivered as
/// `delivery` says.
pub fn session_failure_stub_runner(delivery: FailureDelivery) -> AdapterRunner {
    Arc::new(move |ctx: AdapterCtx| {
        Box::pin(async move {
            run_agent_connection(
                ctx.name,
                ctx.generation,
                session_failure_stub_agent(delivery),
                TraceLog::new(),
                ctx.cmd_rx,
                ctx.state,
                ctx.ready,
            )
            .await
        }) as BoxFuture<'static, Result<()>>
    })
}
