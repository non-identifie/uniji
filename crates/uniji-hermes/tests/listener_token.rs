//! `uniji translator run hermes`' listener refuses a handshake without the listener token.

use std::net::SocketAddr;
use std::time::Duration;
use uniji_protocol::initialize::InitializeRequestExt;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio_tungstenite::WebSocketStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::{Error, Message};
use uniji_hermes::Login;
use uniji_hermes::testing::FakeHermes;
use uniji_server::listener_token::ListenerToken;

use crate::common;

type Socket = WebSocketStream<TcpStream>;

async fn translator(token: ListenerToken) -> (SocketAddr, FakeHermes) {
    let fake = FakeHermes::start(common::USERNAME, common::PASSWORD).await;
    fake.play(common::TAPE);
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("binds");
    let addr = listener.local_addr().expect("bound");
    let config = uniji_hermes::Config {
        listen: addr,
        login: Login {
            url: fake.url(),
            username: common::USERNAME.into(),
            password: common::PASSWORD.into(),
        },
        token,
    };
    tokio::spawn(uniji_hermes::run_on(listener, config));
    (addr, fake)
}

async fn handshake(addr: SocketAddr, token: Option<&str>) -> Result<Socket, Error> {
    let mut request = format!("ws://{addr}/").into_client_request()?;
    if let Some(token) = token {
        request.headers_mut().insert(
            "Authorization",
            format!("Bearer {token}").parse().expect("a header value"),
        );
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        match TcpStream::connect(addr).await {
            Ok(stream) => {
                return tokio_tungstenite::client_async(request, stream)
                    .await
                    .map(|(socket, _)| socket);
            }
            Err(_) if tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Err(error) => panic!("never listened: {error}"),
        }
    }
}

fn status(result: Result<Socket, Error>) -> u16 {
    match result {
        Err(Error::Http(response)) => response.status().as_u16(),
        Err(other) => panic!("expected an http refusal, got {other}"),
        Ok(_) => panic!("the handshake completed"),
    }
}

async fn initializes(socket: &mut Socket) -> bool {
    let initialize = uniji_protocol::initialize::InitializeRequest::uniji_client(
        uniji_protocol::initialize::Implementation::new("uniji-test", "0.0.0"),
    );
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": initialize});
    socket
        .send(Message::text(request.to_string()))
        .await
        .expect("sends");
    while let Some(message) = tokio::time::timeout(Duration::from_secs(10), socket.next())
        .await
        .expect("answered in time")
    {
        if let Ok(Message::Text(text)) = message {
            let reply: Value = serde_json::from_str(&text).expect("json");
            if reply["id"] == json!(1) {
                return reply.get("result").is_some();
            }
        }
    }
    false
}

#[tokio::test]
async fn a_handshake_without_the_token_is_refused_from_loopback() {
    let (addr, _hermes) = translator(ListenerToken::fixed("t0k3n".into())).await;
    assert_eq!(status(handshake(addr, None).await), 401);
}

#[tokio::test]
async fn a_wrong_token_is_refused() {
    let (addr, _hermes) = translator(ListenerToken::fixed("t0k3n".into())).await;
    assert_eq!(status(handshake(addr, Some("wrong")).await), 401);
}

#[tokio::test]
async fn the_right_token_completes_initialize() {
    let (addr, _hermes) = translator(ListenerToken::fixed("t0k3n".into())).await;
    let mut socket = handshake(addr, Some("t0k3n")).await.expect("admitted");
    assert!(initializes(&mut socket).await);
}
