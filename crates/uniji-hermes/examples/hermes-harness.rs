//! A loopback Hermes dashboard for the Swift tests, playing the recorded tape:
//! prints `listening <url>`, `username <name>`, `password <password>` and
//! `session <id>`, then serves until stdin closes.

use serde_json::Value;
use tokio::io::AsyncReadExt;
use uniji_hermes::testing::FakeHermes;

const TAPE: &str = include_str!("../tests/fixtures/recorded.tape.jsonl");
const USERNAME: &str = "harness";
const PASSWORD: &str = "harness";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let header: Value = serde_json::from_str(TAPE.lines().next().unwrap_or_default())?;
    let session = header["session"].as_str().unwrap_or_default();
    let hermes = FakeHermes::start(USERNAME, PASSWORD).await;
    hermes.play(TAPE);
    println!("listening {}", hermes.url());
    println!("username {USERNAME}");
    println!("password {PASSWORD}");
    println!("session {session}");
    let mut sink = Vec::new();
    tokio::io::stdin().read_to_end(&mut sink).await?;
    Ok(())
}
