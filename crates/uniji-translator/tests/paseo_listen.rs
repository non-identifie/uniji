//! `uniji-translator run paseo --listen` reads its Paseo address as a declared backend's
//! is read, so `host:port` reaches the daemon's `/ws`.

#![allow(clippy::expect_used)]

use std::process::{Child, Command, Stdio};
use std::time::Duration;

use uniji_client::handshake;
use uniji_client::websocket::WebSocketLink;
use uniji_protocol::initialize::Implementation;
use uniji_server::listener_token::{ListenerToken, TOKEN_FILE};

struct Killed(Child);

impl Drop for Killed {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .expect("binds")
        .local_addr()
        .expect("bound")
        .port()
}

#[tokio::test]
async fn a_host_and_port_reaches_the_daemons_socket() {
    let paseo = uniji_paseo::testing::FakePaseo::start(None).await;
    let data = tempfile::tempdir().expect("a data directory");
    let token_dir = data.path().join("paseo");
    std::fs::create_dir_all(&token_dir).expect("creates");
    let token = ListenerToken::ensure(&token_dir.join(TOKEN_FILE))
        .expect("mints")
        .read()
        .expect("reads");
    let listen = format!("127.0.0.1:{}", free_port());
    let _translator = Killed(
        Command::new(env!("CARGO_BIN_EXE_uniji-translator"))
            .arg("--data-dir")
            .arg(data.path())
            .args(["run", "paseo", "--listen", &listen])
            .args(["--paseo", &format!("127.0.0.1:{}", paseo.port)])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .spawn()
            .expect("starts"),
    );

    let link = tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            match WebSocketLink::connect(&format!("ws://{listen}/"), Some(&token)).await {
                Ok(link) => return link,
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    })
    .await
    .expect("the translator listens once Paseo answers");
    let client = Implementation::new("paseo-listen-test", "1");

    tokio::time::timeout(Duration::from_secs(30), handshake(link, &client))
        .await
        .expect("the handshake answers")
        .expect("initialized");
}
