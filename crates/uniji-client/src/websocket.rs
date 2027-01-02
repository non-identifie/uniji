//! A WebSocket to a `uniji` backend: a daemon's listener, reached at `ws://` or
//! `wss://` with the device token `uniji server add` kept.

use std::fmt;
use std::sync::Arc;

use anyhow::{Context as _, Result};
use futures::stream::{SplitSink, SplitStream};
use futures::{SinkExt as _, StreamExt as _};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;
use tokio_tungstenite::tungstenite::http::{HeaderValue, StatusCode, header};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{self, Message};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, connect_async_tls_with_config,
};

use crate::Refused;
use crate::link::{Incoming, LineSink, LineSource, Link, Receiving, Sending};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// The largest message the Uniji transport lets a peer send, which a server
/// sends in a single frame.
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

fn protocol_sized() -> WebSocketConfig {
    WebSocketConfig::default()
        .max_message_size(Some(MAX_MESSAGE))
        .max_frame_size(Some(MAX_MESSAGE))
}

/// A WebSocket to a backend serving the Uniji protocol, one message per frame.
pub struct WebSocketLink {
    socket: Socket,
}

impl fmt::Debug for WebSocketLink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketLink").finish_non_exhaustive()
    }
}

impl WebSocketLink {
    /// Opens a WebSocket to `address`, presenting `token` as its bearer, or
    /// nothing for a server that asks for none.
    ///
    /// # Errors
    ///
    /// When `address` is not a `ws://` or `wss://` URL, `token` would cross
    /// `ws://` to a host that is not loopback, tailnet or private, nothing
    /// answers there, or the server refuses the upgrade. A refusal of the token, or of its
    /// absence, names `uniji server add`, which pairs a device and keeps its
    /// token.
    pub async fn connect(address: &str, token: Option<&str>) -> Result<Self> {
        let mut request = address
            .into_client_request()
            .with_context(|| format!("{address} is not a ws:// or wss:// address"))?;
        if let Some(token) = token {
            let uri = request.uri();
            uniji_protocol::credential::refuse_cleartext(
                uri.scheme_str() == Some("wss"),
                uri.host().unwrap_or_default(),
            )
            .map_err(|cleartext| Refused(cleartext.to_string()))?;
            let bearer = HeaderValue::from_str(&format!("Bearer {token}"))
                .context("the device token is not a header value")?;
            request.headers_mut().insert(header::AUTHORIZATION, bearer);
        }
        let tls = Connector::Rustls(Arc::new(uniji_server::tls::client_config()?));
        match connect_async_tls_with_config(request, Some(protocol_sized()), false, Some(tls)).await
        {
            Ok((socket, _response)) => Ok(Self { socket }),
            Err(tungstenite::Error::Http(response))
                if matches!(
                    response.status(),
                    StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                ) =>
            {
                let refused = match token {
                    Some(_) => format!(
                        "{address} refused this client's device token; pair again with \
                         `uniji server add`"
                    ),
                    None => format!(
                        "{address} asks for a device token and this client holds none; pair \
                         with `uniji server add`"
                    ),
                };
                Err(Refused(refused).into())
            }
            Err(error) => Err(error).with_context(|| format!("opening a WebSocket to {address}")),
        }
    }
}

impl Link for WebSocketLink {
    fn split(self: Box<Self>) -> (Box<dyn LineSink>, Box<dyn LineSource>) {
        let (frames_out, frames_in) = self.socket.split();
        (
            Box::new(WebSocketSink { frames_out }),
            Box::new(WebSocketSource { frames_in }),
        )
    }
}

struct WebSocketSink {
    frames_out: SplitSink<Socket, Message>,
}

impl fmt::Debug for WebSocketSink {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketSink").finish_non_exhaustive()
    }
}

impl LineSink for WebSocketSink {
    fn send_line<'a>(&'a mut self, line: &'a str) -> Sending<'a> {
        Box::pin(async move {
            self.frames_out
                .send(Message::text(line))
                .await
                .map_err(std::io::Error::other)
        })
    }
}

struct WebSocketSource {
    frames_in: SplitStream<Socket>,
}

impl fmt::Debug for WebSocketSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketSource").finish_non_exhaustive()
    }
}

impl LineSource for WebSocketSource {
    fn next_incoming(&mut self) -> Receiving<'_> {
        Box::pin(async move {
            loop {
                return match self.frames_in.next().await {
                    Some(Ok(Message::Text(text))) => Incoming::Line(text.as_str().to_owned()),
                    Some(Ok(Message::Close(frame))) => Incoming::Closed {
                        reason: frame
                            .filter(|frame| frame.code != CloseCode::Normal)
                            .map(|frame| format!("closed ({}): {}", frame.code, frame.reason)),
                    },
                    // Pings are answered by the socket as it reads.
                    Some(Ok(_)) => continue,
                    Some(Err(error)) => Incoming::Closed {
                        reason: Some(error.to_string()),
                    },
                    None => Incoming::Closed { reason: None },
                };
            }
        })
    }
}

#[cfg(test)]
mod tests {
    use uniji_daemon::testing::WebSocketDaemon;
    use uniji_protocol::initialize::Implementation;

    use super::*;
    use crate::handshake;

    const DEVICE_TOKEN: &str = "device-token-for-the-test";
    const UNPAIRED: &str = "a-token-it-never-paired";

    fn client() -> Implementation {
        Implementation::new("uniji-client-test", "0")
    }

    #[tokio::test]
    async fn websocket_handshakes_with_a_device_token() {
        let daemon = WebSocketDaemon::admitting(DEVICE_TOKEN)
            .await
            .expect("the daemon serves");

        let link = WebSocketLink::connect(&daemon.address(), Some(DEVICE_TOKEN))
            .await
            .unwrap_or_else(|error| panic!("the token is admitted; got {error:#}"));
        let connection = handshake(link, &client())
            .await
            .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"));

        assert_eq!(connection.initialized.info.name, "uniji-daemon");
    }

    #[tokio::test]
    async fn websocket_handshakes_with_no_token_where_none_is_asked() {
        let daemon = WebSocketDaemon::asking_none()
            .await
            .expect("the daemon serves");

        let link = WebSocketLink::connect(&daemon.address(), None)
            .await
            .unwrap_or_else(|error| panic!("no token is asked; got {error:#}"));
        let connection = handshake(link, &client())
            .await
            .unwrap_or_else(|error| panic!("the handshake completes; got {error:#}"));

        assert_eq!(connection.initialized.info.name, "uniji-daemon");
    }

    #[tokio::test]
    async fn websocket_refusal_names_backend_add() {
        let daemon = WebSocketDaemon::admitting(DEVICE_TOKEN)
            .await
            .expect("the daemon serves");

        for presented in [Some(UNPAIRED), None] {
            let Err(error) = WebSocketLink::connect(&daemon.address(), presented).await else {
                panic!("{presented:?} must be refused");
            };
            let message = format!("{error:#}");
            assert!(
                message.contains("uniji server add"),
                "names how to pair; got {message}"
            );
            assert!(
                !message.contains(UNPAIRED),
                "the error carries no token; got {message}"
            );
        }
    }

    #[tokio::test]
    async fn a_token_is_refused_over_ws_to_a_public_host_before_dialling() {
        for address in ["ws://203.0.113.7:9", "ws://example.com:9/"] {
            let Err(error) = WebSocketLink::connect(address, Some(DEVICE_TOKEN)).await else {
                panic!("{address} must be refused");
            };
            assert!(
                Refused::within(&error) && error.to_string().contains("in cleartext"),
                "refused by the cleartext check, not a dial; got {error:#}"
            );
            assert!(!format!("{error:#}").contains(DEVICE_TOKEN));
        }
    }

    #[tokio::test]
    async fn a_wss_dial_opens_tls_and_fails_with_an_error_when_the_server_hangs_up() {
        const TLS_HANDSHAKE_RECORD: u8 = 0x16;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let address = format!("wss://{}", listener.local_addr().expect("bound"));
        let opened = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("the client connects");
            tokio::io::AsyncReadExt::read_u8(&mut stream).await
        });

        let Err(error) = WebSocketLink::connect(&address, Some(DEVICE_TOKEN)).await else {
            panic!("the server hung up");
        };

        assert!(format!("{error:#}").contains(&address), "got {error:#}");
        let first = opened.await.expect("the server ran").expect("a byte");
        assert_eq!(first, TLS_HANDSHAKE_RECORD);
    }

    #[tokio::test]
    async fn a_forbidden_upgrade_names_backend_add() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let address = format!("ws://{}", listener.local_addr().expect("bound"));
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("the client connects");
            let mut head = [0; 4096];
            let _ = tokio::io::AsyncReadExt::read(&mut stream, &mut head).await;
            let _ = tokio::io::AsyncWriteExt::write_all(
                &mut stream,
                b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await;
        });

        let Err(error) = WebSocketLink::connect(&address, Some(UNPAIRED)).await else {
            panic!("a 403 is a refusal");
        };
        let message = format!("{error:#}");
        assert!(message.contains("uniji server add"), "got {message}");
    }

    #[tokio::test]
    async fn a_frame_past_tungstenites_default_limit_arrives_whole() {
        const PAST_DEFAULT: usize = 17 * 1024 * 1024;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let address = format!("ws://{}", listener.local_addr().expect("bound"));
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("the client connects");
            let mut server =
                tokio_tungstenite::accept_async_with_config(stream, Some(protocol_sized()))
                    .await
                    .expect("the upgrade completes");
            server
                .send(Message::text("a".repeat(PAST_DEFAULT)))
                .await
                .expect("the frame is sent");
            let _ = server.next().await;
        });

        let link = WebSocketLink::connect(&address, None)
            .await
            .unwrap_or_else(|error| panic!("the upgrade completes; got {error:#}"));
        let (_sink, mut source) = Box::new(link).split();
        match source.next_incoming().await {
            Incoming::Line(message) => assert_eq!(message.len(), PAST_DEFAULT),
            closed => panic!("the frame arrives; got {closed:?}"),
        }
    }
}
