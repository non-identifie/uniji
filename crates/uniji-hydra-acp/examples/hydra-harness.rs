//! A loopback hydra-acp daemon for the Swift tests: prints `listening <url>`
//! and `token <token>`, then serves one session until stdin closes.

use serde_json::json;
use tokio::io::AsyncReadExt;
use uniji_hydra_acp::testing::FakeHydra;

const TOKEN: &str = "harness";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let hydra = FakeHydra::start(TOKEN).await;
    hydra.add_session("harness-session");
    hydra.put_row(json!({
        "sessionId": "harness-session",
        "agentId": "claude-acp",
        "cwd": "/work",
        "title": "a hydra session",
        "status": "warm",
        "busy": false,
        "awaitingInput": false,
        "attachedClients": 0,
        "updatedAt": "2026-10-16T18:01:23.000Z",
    }));
    println!("listening {}", hydra.url);
    println!("token {TOKEN}");
    let mut sink = Vec::new();
    tokio::io::stdin().read_to_end(&mut sink).await?;
    Ok(())
}
