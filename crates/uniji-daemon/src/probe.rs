//! Spawn an adapter and run ACP's `initialize`, nothing more: no session, no
//! prompt, no sign-in. `uniji agent add` and `upgrade` check a command with it
//! before writing it, and `outdated` reads the version it answers with.

use std::time::Duration;

use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::schema::{InitializeRequest, InitializeResponse};
use agent_client_protocol::{AcpAgent, Client, ConnectTo};
use anyhow::{Context, Result, anyhow};

use crate::acp::agent_config;
use crate::client_capabilities::client_capabilities;

/// What an adapter said to `initialize`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Answer {
    /// Absent when the agent sends no `agentInfo`.
    pub agent: Option<String>,
    /// The version in `agentInfo`; absent when the agent names none.
    pub version: Option<String>,
    /// The names of the sign-in methods the agent offers.
    pub sign_in: Vec<String>,
}

impl Answer {
    fn of(response: &InitializeResponse) -> Self {
        Self {
            agent: response.agent_info.as_ref().map(|info| {
                let name = info.title.as_deref().unwrap_or(&info.name);
                format!("{name} {}", info.version).trim().to_string()
            }),
            version: response
                .agent_info
                .as_ref()
                .map(|info| info.version.trim().to_string())
                .filter(|version| !version.is_empty()),
            sign_in: response
                .auth_methods
                .iter()
                .map(|method| method.name().to_string())
                .collect(),
        }
    }
}

/// # Errors
///
/// An unresolvable program, an agent that exits or errors, or a timeout.
pub async fn initialize(command: &str, within: Duration) -> Result<Answer> {
    let parts = shell_words::split(command).context("parsing agent command")?;
    crate::preflight::check(&parts).map_err(|message| anyhow!("{message}"))?;
    initialize_agent(AcpAgent::new(agent_config(parts)?), Some(command), within).await
}

async fn initialize_agent(
    agent: impl ConnectTo<Client> + 'static,
    command: Option<&str>,
    within: Duration,
) -> Result<Answer> {
    let handshake = Client.v1().connect_with(agent, async |cx| {
        cx.send_request(
            InitializeRequest::new(ProtocolVersion::V1)
                .client_capabilities(client_capabilities(command)),
        )
        .block_task()
        .await
    });
    match tokio::time::timeout(within, handshake).await {
        Ok(Ok(response)) => Ok(Answer::of(&response)),
        Ok(Err(error)) => Err(anyhow!("the agent did not answer initialize: {error}")),
        Err(_) => Err(anyhow!(
            "the agent did not answer initialize within {}s",
            within.as_secs_f32()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BRIEF: Duration = Duration::from_secs(10);

    #[tokio::test]
    async fn an_agent_that_answers_initialize_passes() {
        let answer = initialize_agent(crate::testing::stub_agent("probe", None), None, BRIEF)
            .await
            .expect("answers");
        assert_eq!(answer.sign_in, Vec::<String>::new());
    }

    #[tokio::test]
    async fn a_program_that_is_not_installed_names_itself() {
        let error = initialize("uniji-definitely-not-installed acp", BRIEF)
            .await
            .expect_err("refused");
        assert!(
            error.to_string().contains("uniji-definitely-not-installed"),
            "{error}"
        );
    }

    #[tokio::test]
    async fn a_probed_program_is_told_to_open_no_browser() {
        let dir = tempfile::tempdir().expect("tempdir");
        let seen = dir.path().join("seen");
        let command = format!(
            "sh -c 'printf \"%s\" \"${{NO_BROWSER-unset}}\" > {}'",
            seen.display()
        );
        initialize(&command, BRIEF).await.expect_err("it exits");
        assert_eq!(std::fs::read_to_string(&seen).expect("it ran"), "1");
    }

    #[tokio::test]
    async fn a_program_that_exits_fails() {
        initialize("sh -c 'exit 3'", BRIEF)
            .await
            .expect_err("an exited agent fails");
    }

    #[tokio::test]
    async fn a_program_that_never_answers_times_out() {
        let error = initialize("sleep 30", Duration::from_millis(300))
            .await
            .expect_err("times out");
        assert!(error.to_string().contains("within"), "{error}");
    }
}
