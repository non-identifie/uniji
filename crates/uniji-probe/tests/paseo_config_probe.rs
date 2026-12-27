//! Manual real-agent check: `just agent-check paseo --agent codex`.

use uniji_paseo::{Delivery, Endpoint, Pipe, open_pipe};
use uniji_probe::{Wire, config};

struct PipeWire(Pipe);
impl Wire for PipeWire {
    fn send(&mut self, frame: String) -> impl Future<Output = anyhow::Result<()>> {
        std::future::ready(self.0.send(frame).map_err(Into::into))
    }
    async fn next(&mut self) -> Option<String> {
        match self.0.next().await {
            Delivery::Frame(frame) => Some(frame),
            Delivery::Closed(_) => None,
        }
    }
}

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
    let adapter = std::env::var("UNIJI_AGENT_CHECK_ADAPTER").expect("adapter id");
    let output = std::env::var("UNIJI_AGENT_CHECK_REPORT").expect("report path");
    let cwd = tempfile::tempdir().expect("temporary working directory");
    let mut connection = 0;
    let report = config::run(
        async || {
            connection += 1;
            Ok(PipeWire(
                open_pipe(Endpoint::Direct {
                    url: url.clone(),
                    password: password.clone(),
                    client_id: format!("uniji-agent-check-{}-{connection}", std::process::id()),
                })
                .await?,
            ))
        },
        &adapter,
        cwd.path(),
        config::Control {
            cancel_file: std::env::var_os("UNIJI_AGENT_CHECK_CANCEL_FILE").map(Into::into),
            session_file: std::env::var_os("UNIJI_AGENT_CHECK_SESSION_FILE").map(Into::into),
        },
    )
    .await;
    std::fs::write(
        output,
        serde_json::to_vec_pretty(&report).expect("serializable report"),
    )
    .expect("write report");
    assert!(
        report.passed(),
        "failed or absent configuration cases: {:?}",
        report.readings
    );
}
