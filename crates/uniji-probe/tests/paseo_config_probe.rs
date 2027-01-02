//! Manual real-agent check: `just agent-check paseo --agent codex`.

use uniji_paseo::{Endpoint, open_pipe};

use crate::support::check_configuration;

#[tokio::test]
#[ignore = "real backend and agent; run just agent-check paseo --agent <id>"]
async fn agent_configuration() {
    let url = std::env::var("UNIJI_AGENT_CHECK_URL").expect("backend URL");
    let password = std::env::var("UNIJI_AGENT_CHECK_TOKEN_FILE")
        .ok()
        .map(|path| {
            std::fs::read_to_string(path)
                .expect("read password file")
                .trim()
                .to_string()
        });
    let mut connection = 0;
    check_configuration(async || {
        connection += 1;
        Ok(open_pipe(Endpoint::Direct {
            url: url.clone(),
            password: password.clone(),
            client_id: format!("uniji-agent-check-{}-{connection}", std::process::id()),
        })
        .await?)
    })
    .await;
}
