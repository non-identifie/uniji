//! What the real-agent configuration checks share.

use uniji_probe::{Wire, config};

/// Runs the scenario `just agent-check` asks for, and fails unless every case passed.
pub(crate) async fn check_configuration<W: Wire>(open: impl AsyncFnMut() -> anyhow::Result<W>) {
    let adapter = std::env::var("UNIJI_AGENT_CHECK_ADAPTER").expect("adapter id");
    let output = std::env::var("UNIJI_AGENT_CHECK_REPORT").expect("report path");
    let cwd = tempfile::tempdir().expect("temporary working directory");
    let report = config::run(
        open,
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
