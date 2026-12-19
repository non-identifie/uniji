//! A loopback Paseo daemon for the Swift tests: prints `listening <port>` and
//! `password <password>`, then serves until stdin closes.

use tokio::io::AsyncReadExt;
use uniji_paseo::testing::FakePaseo;

const PASSWORD: &str = "harness";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let paseo = FakePaseo::start(Some(PASSWORD)).await;
    println!("listening {}", paseo.port);
    println!("password {PASSWORD}");
    let mut sink = Vec::new();
    tokio::io::stdin().read_to_end(&mut sink).await?;
    Ok(())
}
