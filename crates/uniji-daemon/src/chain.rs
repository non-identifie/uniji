//! Assembly of the conductor chain the daemon's agent session runs through.
//!
//! The daemon talks to a [`ConductorImpl`] in agent mode, which presents as a single agent
//! while routing every message through a chain of proxies to the real adapter:
//!
//! ```text
//! daemon (Client) ↔ conductor ↔ trace proxy ↔ ACP adapter (Agent)
//! ```
//!
//! Which proxies are in the chain is the wiring decision this function owns —
//! nothing downstream of it knows the chain exists.

use agent_client_protocol::{Agent, Client, ConnectTo};
use agent_client_protocol_conductor::{ConductorImpl, ProxiesAndAgent};

use crate::proxy::{TraceLog, trace_proxy};

/// Wrap `agent` in a conductor chain carrying the trace proxy.
///
/// The result is itself a `ConnectTo<Client>`, so it drops into the same slot
/// the bare agent component occupied.
pub(crate) fn agent_chain(
    agent: impl ConnectTo<Client> + 'static,
    trace: TraceLog,
) -> ConductorImpl<Agent> {
    ConductorImpl::new_agent(
        "uniji",
        ProxiesAndAgent::new(agent).proxy(trace_proxy(trace)),
    )
}

#[cfg(test)]
mod tests {
    use agent_client_protocol::schema::ProtocolVersion;
    use agent_client_protocol::util::MatchDispatch;
    use agent_client_protocol::v1::schema::{
        InitializeRequest, SessionNotification, SessionUpdate,
    };
    use agent_client_protocol::v1::{ConnectionTo, SessionMessage, SessionSetup};
    use agent_client_protocol::{Agent, Client};

    use super::agent_chain;
    use crate::proxy::{Direction, TraceLog};
    use crate::testing::{CHUNKS, plain_stub_agent as stub_agent};

    /// Drives a real session — initialize, `session/new`, prompt, streamed
    /// response — through conductor → trace proxy → stub agent, and asserts the
    /// proxy observed traffic in both directions.
    #[tokio::test]
    async fn chained_proxy_observes_a_session_round_trip_in_both_directions() {
        let trace = TraceLog::new();
        let chain = agent_chain(stub_agent(), trace.clone());

        let streamed = Client
            .v1()
            .name("test-client")
            .connect_with(chain, async move |cx: ConnectionTo<Agent>| {
                cx.send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;

                let SessionSetup { mut session, .. } =
                    cx.build_session_cwd()?.block_task().start_session().await?;
                session.send_prompt("ping")?;

                let mut streamed = String::new();
                loop {
                    match session.read_update().await? {
                        SessionMessage::Message(dispatch) => {
                            MatchDispatch::new(dispatch.into_raw())
                                .if_notification(async |notification: SessionNotification| {
                                    if let SessionUpdate::AgentMessageChunk(chunk) =
                                        notification.update
                                        && let agent_client_protocol::v1::schema::ContentBlock::Text(
                                            text,
                                        ) = chunk.content
                                    {
                                        streamed.push_str(&text.text);
                                    }
                                    Ok(())
                                })
                                .await
                                .otherwise_ignore()?;
                        }
                        SessionMessage::PromptResponse(response) => {
                            response?;
                            break;
                        }
                        _ => {}
                    }
                }

                Ok(streamed)
            })
            .await
            .expect("session through the conductor chain");

        // Protocol semantics are unchanged from the client's view: the prompt
        // streamed back exactly what the stub agent sent.
        assert_eq!(streamed, CHUNKS.concat());

        let downstream = trace.methods(Direction::Downstream);
        let upstream = trace.methods(Direction::Upstream);

        assert!(
            !downstream.is_empty(),
            "trace proxy saw no client-to-agent traffic; records: {:?}",
            trace.records()
        );
        assert!(
            !upstream.is_empty(),
            "trace proxy saw no agent-to-client traffic; records: {:?}",
            trace.records()
        );

        // Both directions carry real session traffic, not just the handshake.
        assert!(
            downstream.iter().any(|method| method == "session/prompt"),
            "expected the prompt to pass through the proxy; saw {downstream:?}"
        );
        assert!(
            upstream.iter().any(|method| method == "session/update"),
            "expected streamed updates to pass back through the proxy; saw {upstream:?}"
        );
    }
}
