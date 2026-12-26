//! The host's WebSocket, as the SDK's transport.

use ahp::{Transport, TransportError, TransportMessage};
use futures::{SinkExt, StreamExt};
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};
use uniji_server::upload::MAX_UPLOAD;

use crate::connect::Error;

pub(crate) struct WebSocket(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl WebSocket {
    pub(crate) async fn dial(url: &str) -> Result<Self, Error> {
        match connect_async_with_config(url, Some(config()), false).await {
            Ok((stream, _)) => Ok(Self(stream)),
            Err(WsError::Http(response)) if [401, 403].contains(&response.status().as_u16()) => {
                Err(Error::Refused(format!(
                    "the host answered {}",
                    response.status()
                )))
            }
            Err(error) => Err(Error::Unreachable(error.into())),
        }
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

impl Transport for WebSocket {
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

    #[test]
    fn a_frame_holds_an_upload_at_its_advertised_size_once_encoded() {
        let encoded = usize::try_from(MAX_UPLOAD.div_ceil(3) * 4).expect("fits");
        let config = super::config();
        assert!(config.max_frame_size.is_some_and(|size| size > encoded));
        assert!(config.max_message_size.is_some_and(|size| size > encoded));
    }
}
