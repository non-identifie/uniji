//! Manual real-agent check: `just agent-check hydra --agent codex-acp`.

use uniji_hydra_acp::open_pipe;

use crate::support::check_configuration;

#[tokio::test]
#[ignore = "real backend and agent; run just agent-check hydra --agent <id>"]
async fn agent_configuration() {
    let url = std::env::var("UNIJI_AGENT_CHECK_URL").expect("backend URL");
    let token_file = std::env::var("UNIJI_AGENT_CHECK_TOKEN_FILE").expect("token file");
    let token = std::fs::read_to_string(token_file).expect("read token file");
    check_configuration(async || Ok(open_pipe(&url, token.trim()).await?.into_served())).await;
}
