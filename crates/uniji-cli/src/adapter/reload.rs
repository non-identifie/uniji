//! `_sh.uniji/agents/reload`, sent to the instance's running daemon.

use anyhow::{Context, Result, anyhow};
use uniji_protocol::daemon::{DaemonRequest, ReloadAgentsResponse};
use uniji_protocol::envelope::ResponsePayload;

/// Asks the instance's running daemon to reread its agents' commands, and answers the ones
/// that changed; `None` when no daemon runs.
pub(crate) fn running_daemon(instance: &uniji_config::Instance) -> Result<Option<Vec<String>>> {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let Some(mut connection) = uniji_client::daemon::connect_existing(
                &instance.socket(),
                &crate::client_implementation(),
            )
            .await?
            else {
                return Ok(None);
            };
            let request = DaemonRequest::ReloadAgents;
            let (id, _) = connection
                .writer
                .send_method(request.method(), request.params())
                .await?;
            match crate::print::await_response(&mut connection.lines, &id).await? {
                ResponsePayload::Result(answer) => {
                    let reloaded: ReloadAgentsResponse = serde_json::from_value(answer)
                        .context("reading the daemon's answer to the reload")?;
                    Ok(Some(reloaded.changed))
                }
                ResponsePayload::Error(error) => Err(anyhow!("{}", error.message)),
                _ => Err(anyhow!(
                    "the daemon answered the reload with an unknown payload"
                )),
            }
        })
}
