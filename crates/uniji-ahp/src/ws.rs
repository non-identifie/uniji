//! The host's WebSocket, as the SDK's transport.

use std::path::Path;
use std::sync::Arc;

use ahp::{Transport, TransportError, TransportMessage};
use futures::{SinkExt, StreamExt};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpStream, UnixStream};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{
    Connector, MaybeTlsStream, WebSocketStream, client_async_with_config,
    connect_async_tls_with_config,
};
use uniji_server::upload::MAX_UPLOAD;

use crate::connect::Error;

pub(crate) struct WebSocket<S = MaybeTlsStream<TcpStream>>(WebSocketStream<S>);

impl WebSocket {
    pub(crate) async fn dial(url: &str) -> Result<Self, Error> {
        let tls = uniji_server::tls::client_config().map_err(Error::Unreachable)?;
        let tls = Connector::Rustls(Arc::new(tls));
        match connect_async_tls_with_config(url, Some(config()), false, Some(tls)).await {
            Ok((stream, _)) => Ok(Self(stream)),
            Err(error) => Err(not_upgraded(error)),
        }
    }
}

impl WebSocket<UnixStream> {
    /// `url` is what the upgrade asks for over the socket at `path`.
    pub(crate) async fn dial_socket(path: &Path, url: &str) -> Result<Self, Error> {
        let stream = UnixStream::connect(path)
            .await
            .map_err(|error| Error::Unreachable(error.into()))?;
        match client_async_with_config(url, stream, Some(config())).await {
            Ok((stream, _)) => Ok(Self(stream)),
            Err(error) => Err(not_upgraded(error)),
        }
    }
}

fn not_upgraded(error: WsError) -> Error {
    match error {
        WsError::Http(response) if [401, 403].contains(&response.status().as_u16()) => {
            Error::Refused(format!("the host answered {}", response.status()))
        }
        error => Error::Unreachable(error.into()),
    }
}

/// Room for an upload at its advertised size, base64-encoded in one JSON frame, which a host
/// echoes or answers whole.
fn config() -> WebSocketConfig {
    let room = usize::try_from(MAX_UPLOAD.saturating_mul(2)).unwrap_or(usize::MAX);
    WebSocketConfig::default()
        .max_frame_size(Some(room))
        .max_message_size(Some(room))
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send + 'static> Transport for WebSocket<S> {
    async fn send(&mut self, message: TransportMessage) -> Result<(), TransportError> {
        let frame = match message {
            TransportMessage::Parsed(message) => Message::Text(
                serde_json::to_string(&message)
                    .map_err(|error| TransportError::Protocol(error.to_string()))?
                    .into(),
            ),
            TransportMessage::Text(text) => Message::Text(text.into()),
            TransportMessage::Binary(bytes) => Message::Binary(bytes.into()),
        };
        self.0
            .send(frame)
            .await
            .map_err(|error| TransportError::Io(error.to_string()))
    }

    async fn recv(&mut self) -> Result<Option<TransportMessage>, TransportError> {
        loop {
            match self.0.next().await {
                None | Some(Ok(Message::Close(_))) => return Ok(None),
                Some(Err(error)) => return Err(TransportError::Io(error.to_string())),
                Some(Ok(Message::Text(text))) => {
                    return Ok(Some(TransportMessage::Text(text.to_string())));
                }
                Some(Ok(Message::Binary(bytes))) => {
                    return Ok(Some(TransportMessage::Binary(bytes.into())));
                }
                Some(Ok(_)) => {}
            }
        }
    }

    async fn close(&mut self) -> Result<(), TransportError> {
        self.0
            .close(None)
            .await
            .map_err(|error| TransportError::Io(error.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use uniji_server::upload::MAX_UPLOAD;

    #[tokio::test]
    async fn a_wss_dial_opens_tls_and_fails_with_an_error_when_the_host_hangs_up() {
        const TLS_HANDSHAKE_RECORD: u8 = 0x16;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("a free port");
        let url = format!("wss://{}", listener.local_addr().expect("bound"));
        let opened = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("the client connects");
            tokio::io::AsyncReadExt::read_u8(&mut stream).await
        });

        let dialled = super::WebSocket::dial(&url).await;

        assert!(matches!(dialled, Err(super::Error::Unreachable(_))));
        let first = opened.await.expect("the host ran").expect("a byte");
        assert_eq!(first, TLS_HANDSHAKE_RECORD);
    }

    #[test]
    fn a_frame_holds_an_upload_at_its_advertised_size_once_encoded() {
        let encoded = usize::try_from(MAX_UPLOAD.div_ceil(3) * 4).expect("fits");
        let config = super::config();
        assert!(config.max_frame_size.is_some_and(|size| size > encoded));
        assert!(config.max_message_size.is_some_and(|size| size > encoded));
    }
}
