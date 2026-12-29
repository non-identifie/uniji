//! `uniji session set`: a session's options changed, a running one's included.

use std::path::Path;

use anyhow::{Context, Result};
use serde_json::Value;

use uniji_client::daemon::Connection;
use uniji_protocol::daemon::OptionChanges;
use uniji_protocol::envelope::{ResponsePayload, RpcError};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{OpenSessionRequest, OpenSessionResponse};
use uniji_protocol::session_options::{
    SessionConfigOption, SetSessionConfigOptionRequest, SetSessionConfigOptionResponse,
};
use uniji_server::option_changes::{Change, asked, check};

use super::act::resume;
use super::{Env, Which, answered, call, connect, resolve};
use crate::exit::{ExitKind, Failure, usage};

/// Changes the options `changes` names, the model first. Without a change of model, nothing is
/// changed unless the agent offers every value.
///
/// # Errors
///
/// When no daemon runs, the session is not listed, `which` is the calling session and `env` is
/// not inside one, or the agent does not offer or take a value.
pub async fn set(
    socket: &Path,
    which: &Which,
    env: Env<'_>,
    changes: &OptionChanges,
) -> Result<()> {
    let mut connection = connect(socket).await?;
    let id = resolve(&mut connection, which, env).await?.id;
    let mut changes = asked(changes);
    let mut options = held(&mut connection, &id).await?;
    check(&mut changes, &options).map_err(usage)?;
    resume(&mut connection, &id, "set").await?;
    let mut made: Vec<&str> = Vec::new();
    for change in &changes {
        options = match make(&mut connection, &id, change, &options).await {
            Ok(options) => options,
            Err(error) if made.is_empty() => return Err(error),
            Err(error) => {
                return Err(error.context(format!("already changed: {}", made.join(", "))));
            }
        };
        made.push(change.name());
    }
    Ok(())
}

async fn held(connection: &mut Connection, id: &str) -> Result<Vec<SessionConfigOption>> {
    let open = OpenSessionRequest {
        session_id: id.to_string(),
        limit: Some(1),
    };
    let opened = call(connection, "set", ClientRequest::OpenSession(open)).await?;
    Ok(serde_json::from_value::<OpenSessionResponse>(opened)
        .context("reading the session's options")?
        .config_options)
}

async fn make(
    connection: &mut Connection,
    id: &str,
    change: &Change,
    options: &[SessionConfigOption],
) -> Result<Vec<SessionConfigOption>> {
    let settled = change.settle(options).map_err(usage)?;
    let request =
        SetSessionConfigOptionRequest::new(id.to_string(), settled.config_id, settled.value);
    let (sent, _) = connection
        .writer
        .send(ClientRequest::SetConfigOption(request))
        .await?;
    let payload = crate::print::await_response(&mut connection.lines, &sent).await?;
    if let ResponsePayload::Error(RpcError { message, data, .. }) = &payload
        && let Some(held) = unconfirmed(message, data.as_ref())
    {
        return Err(Failure::error(
            ExitKind::RequiresAction,
            format!("{}: {held}", change.name()),
        ));
    }
    let answer = answered(&connection.initialized, "set", payload)?;
    Ok(
        serde_json::from_value::<SetSessionConfigOptionResponse>(answer)
            .context("reading the session's options")?
            .config_options,
    )
}

/// What to say of a value the agent takes only once a person confirms it; `None` for any other
/// refusal. docs/protocol/session-config-options.md § A set the agent holds
pub(crate) fn unconfirmed(message: &str, data: Option<&Value>) -> Option<String> {
    data?.get("confirm")?;
    Some(format!(
        "not changed: the agent takes this only once a person confirms it, in the Uniji app or \
         the terminal client: {message}"
    ))
}
