//! The session lifecycle methods v1 editors call: resume, fork, close, delete and `set_title`.
//! Each is the daemon's method of the same name, answered as v1 reads it.

use agent_client_protocol::Client;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    CloseSessionRequest, CloseSessionResponse, DeleteSessionRequest, DeleteSessionResponse,
    ForkSessionRequest, ForkSessionResponse, ResumeSessionRequest, ResumeSessionResponse,
    SetSessionTitleRequest, SetSessionTitleResponse,
};
use serde_json::json;

use super::{Bridge, Opened, commands_of, lower, read, subagents};

type Failure = agent_client_protocol::Error;

/// Opens `session` without a replay: its transcript is the editor's already.
pub(super) async fn resume_session(
    bridge: &Bridge,
    editor: &ConnectionTo<Client>,
    request: &ResumeSessionRequest,
) -> Result<Opened<ResumeSessionResponse>, Failure> {
    let session = request.session_id.to_string();
    bridge.name(&session).await?;
    bridge.hold(editor, &session);
    bridge.opening().insert(session.clone(), Vec::new());
    let resumed = bridge
        .request("session/resume", json!({"sessionId": session}))
        .await?;
    if bridge.shows().subagents {
        subagents::announce_again(&mut bridge.sessions(), editor, &session);
        bridge.list_subagents(editor).await;
    }
    Ok(Opened {
        response: read(json!({"configOptions": lower::config_options(&resumed, bridge.shows())}))?,
        session,
        commands: commands_of(&resumed),
    })
}

/// The fork answers as a new session does, and is the editor's to load and prompt.
pub(super) async fn fork_session(
    bridge: &Bridge,
    request: &ForkSessionRequest,
) -> Result<Opened<ForkSessionResponse>, Failure> {
    let source = request.session_id.to_string();
    bridge.name(&source).await?;
    let forked = bridge
        .request(
            "session/fork",
            json!({"sessionId": source, "cwd": request.cwd}),
        )
        .await?;
    let session = forked["sessionId"].as_str().unwrap_or_default().to_owned();
    bridge.named().insert(session.clone());
    Ok(Opened {
        response: read(json!({
            "sessionId": session,
            "configOptions": lower::config_options(&forked, bridge.shows()),
        }))?,
        session,
        commands: commands_of(&forked),
    })
}

pub(super) async fn close_session(
    bridge: &Bridge,
    request: &CloseSessionRequest,
) -> Result<CloseSessionResponse, Failure> {
    let session = request.session_id.to_string();
    bridge.name(&session).await?;
    bridge
        .request("session/close", json!({"sessionId": session}))
        .await?;
    bridge.release(&session);
    Ok(CloseSessionResponse::new())
}

pub(super) async fn delete_session(
    bridge: &Bridge,
    request: &DeleteSessionRequest,
) -> Result<DeleteSessionResponse, Failure> {
    let session = request.session_id.to_string();
    bridge.name(&session).await?;
    bridge
        .request("session/delete", json!({"sessionId": session}))
        .await?;
    bridge.release(&session);
    bridge.named().remove(&session);
    Ok(DeleteSessionResponse::new())
}

pub(super) async fn set_title(
    bridge: &Bridge,
    request: &SetSessionTitleRequest,
) -> Result<SetSessionTitleResponse, Failure> {
    let session = request.session_id.to_string();
    bridge.name(&session).await?;
    let set = bridge
        .request(
            "session/set_title",
            json!({"sessionId": session, "title": request.title}),
        )
        .await?;
    read(json!({"title": set["title"]}))
}
