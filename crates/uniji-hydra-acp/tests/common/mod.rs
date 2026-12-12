//! A Uniji protocol client of the hub, served by `uniji-server` as a real one is.

use std::sync::Arc;
use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};
use uniji_hydra_acp::Hub;

pub(crate) type Client = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub(crate) async fn served(hub: Arc<Hub>) -> Client {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a loopback port");
    let port = listener.local_addr().expect("bound").port();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            tokio::spawn(uniji_server::serve::connection(
                stream,
                Arc::clone(&hub),
                None,
            ));
        }
    });
    let (client, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{port}"))
        .await
        .expect("connects");
    client
}

pub(crate) fn snapshot_settings() -> insta::Settings {
    let mut settings = insta::Settings::clone_current();
    settings.set_omit_expression(true);
    settings.set_snapshot_path("snapshots");
    settings
}

/// A served client past `initialize`, as a client.
#[allow(
    dead_code,
    reason = "each test binary compiles this module; not all call it"
)]
pub(crate) async fn handshaken(hub: Arc<Hub>) -> Client {
    let mut client = served(hub).await;
    let initialize =
        serde_json::to_value(uniji_protocol::initialize::InitializeRequest::uniji_client(
            uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
        ))
        .expect("serialises");
    let initialized = call(&mut client, 0, "initialize", initialize).await;
    assert!(initialized.get("result").is_some(), "{initialized}");
    client
}

/// The reply to the request, skipping the notifications ahead of it.
pub(crate) async fn call(client: &mut Client, id: u64, method: &str, params: Value) -> Value {
    let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
    client
        .send(Message::text(request.to_string()))
        .await
        .expect("sent");
    loop {
        let frame = tokio::time::timeout(Duration::from_secs(5), client.next())
            .await
            .expect("an answer")
            .expect("open")
            .expect("read");
        let Message::Text(text) = frame else { continue };
        let reply: Value = serde_json::from_str(&text).expect("json");
        if reply["id"] == id {
            return reply;
        }
    }
}

/// Makes `session` active on the client's connection, as a client must before prompting it.
#[allow(
    dead_code,
    reason = "each test binary compiles this module; not all call it"
)]
pub(crate) async fn resumed(client: &mut Client, id: u64, session: &str) {
    let resumed = call(client, id, "session/resume", json!({"sessionId": session})).await;
    assert!(resumed.get("result").is_some(), "{resumed}");
}
