//! Reaching a host: the URL it is dialled at, the versions it may answer, a refusal.

use uniji_ahp::testing::{FakeHost, negotiate};
use uniji_ahp::with_path;
use uniji_server::pipe::OpenError;

#[test]
fn a_url_with_no_path_is_given_the_root_path() {
    assert_eq!(with_path("ws://h:1?tkn=a"), "ws://h:1/?tkn=a");
    assert_eq!(with_path("ws://h:1"), "ws://h:1/");
    assert_eq!(with_path("ws://h:1/ahp"), "ws://h:1/ahp");
    assert_eq!(with_path("wss://h/x?tkn=a"), "wss://h/x?tkn=a");
}

#[tokio::test]
async fn a_1x_host_is_accepted() {
    let host = FakeHost::speaking("1.0.0");
    assert_eq!(negotiate(&host).await.ok().as_deref(), Some("1.0.0"));
}

#[tokio::test]
async fn a_0_9_host_is_accepted() {
    let host = FakeHost::speaking("0.9.0");
    assert_eq!(negotiate(&host).await.ok().as_deref(), Some("0.9.0"));
}

#[tokio::test]
async fn the_handshake_offers_1x_before_0_9() {
    let host = FakeHost::speaking("1.1.0");
    negotiate(&host).await.ok();
    let offered = host.requests("initialize")[0]["protocolVersions"].clone();
    assert_eq!(offered, serde_json::json!(["1.1.0", "1.0.0", "0.9.0"]));
}

#[tokio::test]
async fn an_unknown_version_names_both() {
    let host = FakeHost::speaking("2.0.0");
    assert!(matches!(
        negotiate(&host).await,
        Err(OpenError::UnknownVersion { found, known }) if found == "2.0.0" && known == "1.1.0"
    ));
}

#[tokio::test]
async fn a_refused_handshake_is_a_refusal() {
    let host = FakeHost::refusing(-32007, "token revoked");
    assert!(matches!(
        negotiate(&host).await,
        Err(OpenError::Refused(reason)) if reason.contains("token revoked")
    ));
}

#[tokio::test]
async fn a_host_answering_the_upgrade_401_refuses() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let port = listener.local_addr().expect("an address").port();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut socket, _) = listener.accept().await.expect("a dial");
        let mut request = [0_u8; 1024];
        let _ = socket.read(&mut request).await;
        let _ = socket
            .write_all(b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n")
            .await;
    });

    let refused = uniji_ahp::Hub::connect(uniji_ahp::Login::new(
        &format!("ws://127.0.0.1:{port}"),
        "stale",
    ))
    .await;
    assert!(
        matches!(refused, Err(uniji_ahp::Error::Refused(_))),
        "{:?}",
        refused.err()
    );
}

#[tokio::test]
async fn a_host_is_dialled_over_a_websocket_with_its_token() {
    use futures::{SinkExt, StreamExt};
    use tokio_tungstenite::tungstenite::Message;
    use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let port = listener.local_addr().expect("an address").port();
    let (path_tx, path_rx) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("a dial");
        let mut socket =
            tokio_tungstenite::accept_hdr_async(socket, |request: &Request, response: Response| {
                let _ = path_tx.send(request.uri().to_string());
                Ok(response)
            })
            .await
            .expect("an upgrade");
        while let Some(Ok(Message::Text(text))) = socket.next().await {
            let request: serde_json::Value = serde_json::from_str(&text).expect("JSON");
            if request["method"] == "initialize" {
                let reply = serde_json::json!({ "jsonrpc": "2.0", "id": request["id"], "result": {
                    "protocolVersion": "1.1.0", "serverSeq": 0, "snapshots": []
                } });
                let _ = socket.send(Message::Text(reply.to_string().into())).await;
            }
        }
    });

    let hub = uniji_ahp::Hub::connect(uniji_ahp::Login::new(
        &format!("ws://127.0.0.1:{port}"),
        "a b",
    ))
    .await;
    assert!(hub.is_ok(), "{:?}", hub.err());
    assert_eq!(path_rx.await.expect("a path"), "/?tkn=a%20b");
}
