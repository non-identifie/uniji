//! Paseo's end-to-end-encrypted relay as a transport under `Upstream`: past
//! the box handshake, the frames are the direct `/ws` protocol's.

mod channel;
mod offer;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use crypto_box::SecretKey;
use crypto_box::aead::OsRng;
use futures::channel::mpsc;
use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::time::Instant;
use tokio_tungstenite::Connector;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::{CloseFrame, WebSocketConfig};
use tokio_tungstenite::tungstenite::{self, Message};

pub use channel::{Channel, ChannelError, UnsafeKey};
pub use offer::{Offer, OfferError};

use crate::upstream::{Rejected, Unreachable};

/// Paseo's cap on an encrypted frame, `packages/protocol/src/websocket-message-limit.ts`;
/// a text frame carries it in base64, a third longer.
const MAX_FRAME: usize = 32 * 1024 * 1024 * 4 / 3 + 1024;

/// What Paseo's relay accepts of one sealed message as it travels, base64 included.
/// `packages/protocol/src/websocket-message-limit.ts`
pub const RELAY_CAP: usize = 32 * 1024 * 1024;

/// The nonce and MAC a sealed message carries in front of its ciphertext.
const SEAL_OVERHEAD: usize = 24 + 16;

/// A frame the relay would close the link over.
#[derive(Debug, thiserror::Error)]
#[error("a {size}-byte relay frame is past Paseo's {RELAY_CAP}-byte cap")]
pub struct FrameTooLarge {
    /// What the frame weighs once sealed.
    pub size: usize,
}

/// What `message` weighs on the relay once sealed; a text frame travels in base64.
pub fn sealed_size(message: &Message) -> usize {
    match message {
        Message::Text(text) => (text.len() + SEAL_OVERHEAD).div_ceil(3) * 4,
        Message::Binary(bytes) => bytes.len() + SEAL_OVERHEAD,
        _ => 0,
    }
}

/// Refuses here what Paseo's relay would close the link over.
///
/// # Errors
///
/// When the sealed message is past [`RELAY_CAP`].
pub fn admit(message: &Message) -> Result<(), FrameTooLarge> {
    let size = sealed_size(message);
    if size > RELAY_CAP {
        return Err(FrameTooLarge { size });
    }
    Ok(())
}

/// A daemon that cannot open a frame closes its side with 1011, which the relay
/// passes on to the client as 1012. `packages/relay/src/cloudflare-adapter.ts`
const DROPPED_UNREAD: [u16; 2] = [1011, 1012];

/// The deadlines of a relay link.
#[derive(Debug, Clone, Copy)]
pub struct Timing {
    /// How long the daemon has to answer the box handshake.
    pub handshake: Duration,
    /// How often a ping goes out.
    pub ping_every: Duration,
    /// Silence past `ping_every` plus this ends the link.
    pub pong_within: Duration,
}

/// Paseo's own client's: `packages/client/src/daemon-client.ts`.
impl Default for Timing {
    fn default() -> Self {
        Self {
            handshake: Duration::from_secs(10),
            ping_every: Duration::from_secs(10),
            pong_within: Duration::from_secs(15),
        }
    }
}

/// The relay's daemon never answered the box handshake.
#[derive(Debug, thiserror::Error)]
#[error("the daemon did not answer through the relay within {0:?}; is it running?")]
pub struct HandshakeTimedOut(pub Duration);

/// The relay has no daemon for the pairing, in its own words.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct NoDaemon(pub String);

/// Why the relay link ended, in the relay's own words, carried up as the
/// stream's I/O error.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub struct LinkEnded(pub String);

/// Where plaintext frames go to reach the daemon.
pub type RelaySink = mpsc::UnboundedSender<Message>;
/// Where the daemon's plaintext frames, or the link's end, arrive.
pub type RelayStream = mpsc::UnboundedReceiver<Result<Message, tungstenite::Error>>;

/// A plaintext link to the daemon behind `offer`'s relay.
///
/// # Errors
///
/// When the relay refuses, has no daemon for the pairing, or the daemon does not
/// answer the handshake within `timing.handshake`.
pub async fn dial(offer: &Offer, timing: Timing) -> Result<(RelaySink, RelayStream)> {
    let secret = SecretKey::generate(&mut OsRng);
    let channel = Channel::new(&offer.daemon_public_key, &secret.to_bytes())
        .map_err(|unsafe_key| Rejected(unsafe_key.to_string()))?;
    let config = WebSocketConfig::default()
        .max_message_size(Some(MAX_FRAME))
        .max_frame_size(Some(MAX_FRAME));
    let connector = if offer.use_tls {
        Connector::Rustls(Arc::new(uniji_server::tls::client_config()?))
    } else {
        Connector::Plain
    };
    let (socket, _) = tokio_tungstenite::connect_async_tls_with_config(
        offer.client_url(),
        Some(config),
        false,
        Some(connector),
    )
    .await
    .map_err(|error| Unreachable(format!("the relay at {}: {error}", offer.endpoint)))?;
    let (mut sink, mut stream) = socket.split();

    let hello = json!({
        "type": "e2ee_hello",
        "key": STANDARD.encode(secret.public_key().as_bytes()),
        "capabilities": {"binaryCiphertext": true},
    })
    .to_string();
    let handshake = async {
        let mut resend = tokio::time::interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = resend.tick() => sink.send(Message::text(hello.clone())).await?,
                frame = stream.next() => match frame {
                    Some(Ok(Message::Text(text))) if is_ready(&text) => return anyhow::Ok(()),
                    Some(Ok(Message::Close(frame))) => {
                        return Err(Rejected(closed(frame.as_ref(), false)).into());
                    }
                    None | Some(Err(_)) => {
                        return Err(NoDaemon("the relay closed before the daemon answered".into()).into());
                    }
                    Some(Ok(_)) => {}
                },
            }
        }
    };
    tokio::time::timeout(timing.handshake, handshake)
        .await
        .map_err(|_| HandshakeTimedOut(timing.handshake))??;

    let channel = Arc::new(channel);
    let (plain_tx, plain_rx) = mpsc::unbounded();
    let (heard_tx, heard_rx) = mpsc::unbounded();
    tokio::spawn(seal_outbound(plain_rx, sink, Arc::clone(&channel), timing));
    tokio::spawn(open_inbound(stream, heard_tx, channel, timing));
    Ok((plain_tx, heard_rx))
}

fn is_ready(text: &str) -> bool {
    serde_json::from_str::<Value>(text)
        .is_ok_and(|value| value.get("type").and_then(Value::as_str) == Some("e2ee_ready"))
}

fn closed(frame: Option<&CloseFrame>, opened_any: bool) -> String {
    match frame {
        Some(frame) if DROPPED_UNREAD.contains(&u16::from(frame.code)) && !opened_any => {
            "the daemon dropped the channel before answering; if it keeps doing so, its key changed since pairing, so pair again (`paseo daemon pair`)".into()
        }
        Some(frame) if !frame.reason.is_empty() => frame.reason.to_string(),
        Some(frame) => format!("the relay closed the connection ({})", frame.code),
        None => "the relay closed the connection".into(),
    }
}

async fn seal_outbound(
    mut plain: mpsc::UnboundedReceiver<Message>,
    mut sink: impl futures::Sink<Message> + Unpin,
    channel: Arc<Channel>,
    timing: Timing,
) {
    let ping = json!({"type": "ping"}).to_string();
    let mut pinging =
        tokio::time::interval_at(Instant::now() + timing.ping_every, timing.ping_every);
    loop {
        let sealed = tokio::select! {
            message = plain.next() => match message {
                Some(Message::Text(text)) => Message::text(STANDARD.encode(channel.seal(text.as_bytes()))),
                Some(Message::Binary(bytes)) => Message::binary(channel.seal(&bytes)),
                Some(_) => continue,
                None => break,
            },
            _ = pinging.tick() => Message::text(STANDARD.encode(channel.seal(ping.as_bytes()))),
        };
        if sink.send(sealed).await.is_err() {
            break;
        }
    }
    let _ = sink.close().await;
}

async fn open_inbound(
    mut stream: impl futures::Stream<Item = Result<Message, tungstenite::Error>> + Unpin,
    heard: mpsc::UnboundedSender<Result<Message, tungstenite::Error>>,
    channel: Arc<Channel>,
    timing: Timing,
) {
    let silence = timing.ping_every + timing.pong_within;
    let mut opened_any = false;
    let ending = loop {
        let frame = match tokio::time::timeout(silence, stream.next()).await {
            Err(_) => break Some("the relay stopped answering".to_string()),
            Ok(None | Some(Err(_))) => break None,
            Ok(Some(Ok(frame))) => frame,
        };
        let plain = match frame {
            Message::Text(text) if is_ready(&text) => continue,
            Message::Text(text) => STANDARD
                .decode(text.as_str())
                .or_else(|_| URL_SAFE_NO_PAD.decode(text.as_str().trim_end_matches('=')))
                .ok()
                .and_then(|bundle| channel.open(&bundle).ok())
                .and_then(|plain| String::from_utf8(plain).ok())
                .map(Message::text),
            Message::Binary(bytes) => channel.open(&bytes).ok().map(Message::binary),
            Message::Close(frame) => {
                let reason = closed(frame.as_ref(), opened_any);
                let code = frame.map_or(CloseCode::Abnormal, |frame| frame.code);
                let _ = heard.unbounded_send(Ok(Message::Close(Some(CloseFrame {
                    code,
                    reason: reason.into(),
                }))));
                break None;
            }
            _ => continue,
        };
        let Some(plain) = plain else {
            break Some("a relay frame did not open with this pairing's key".to_string());
        };
        opened_any = true;
        if matches!(&plain, Message::Text(text) if is_pong(text)) {
            continue;
        }
        if heard.unbounded_send(Ok(plain)).is_err() {
            break None;
        }
    };
    if let Some(reason) = ending {
        let _ = heard.unbounded_send(Err(tungstenite::Error::Io(std::io::Error::other(
            LinkEnded(reason),
        ))));
    }
}

fn is_pong(text: &str) -> bool {
    serde_json::from_str::<Value>(text)
        .is_ok_and(|value| value.get("type").and_then(Value::as_str) == Some("pong"))
}

#[cfg(test)]
mod tests {
    use futures::channel::mpsc;
    use serde_json::json;

    use super::*;
    use crate::upstream::{Hello, Upstream};

    fn channel() -> Channel {
        let peer = SecretKey::from([9; 32]).public_key();
        Channel::new(peer.as_bytes(), &[7; 32]).expect("a safe key")
    }

    #[test]
    fn a_sealed_size_is_what_the_relay_carries() {
        let channel = channel();
        for text in ["", "a", "ab", "abc", "hello, relay"] {
            let carried = STANDARD.encode(channel.seal(text.as_bytes())).len();
            assert_eq!(sealed_size(&Message::text(text)), carried, "{text:?}");
        }
        let bytes = vec![0u8; 100];
        assert_eq!(
            sealed_size(&Message::binary(bytes.clone())),
            channel.seal(&bytes).len()
        );
    }

    #[test]
    fn a_frame_is_admitted_up_to_the_cap_and_refused_past_it() {
        let at_cap = vec![0u8; RELAY_CAP - SEAL_OVERHEAD];
        assert!(admit(&Message::binary(at_cap)).is_ok());
        let past = vec![0u8; RELAY_CAP - SEAL_OVERHEAD + 1];
        let refused = admit(&Message::binary(past)).expect_err("past the cap");
        assert_eq!(refused.size, RELAY_CAP + 1);
    }

    #[tokio::test]
    async fn a_message_past_the_cap_is_refused_before_it_is_sent() {
        let (sent, mut heard) = mpsc::unbounded::<Message>();
        let (paseo, stream) = mpsc::unbounded::<Result<Message, std::convert::Infallible>>();
        let server_info = json!({"type": "session", "message": {"type": "status", "payload": {
            "status": "server_info",
        }}});
        paseo
            .unbounded_send(Ok(Message::text(server_info.to_string())))
            .expect("open");
        let hello = Hello {
            client_id: "client-test".into(),
            client_type: "mobile",
            password: None,
        };
        let (upstream, _pushes, _) =
            Upstream::connect_over(sent, stream, &hello, None, Some(admit))
                .await
                .expect("connects");
        assert!(heard.next().await.is_some(), "the hello");

        let upload = upstream
            .request_with_frames("file.upload.request", json!({}), |_| {
                Ok(vec![vec![0; RELAY_CAP]])
            })
            .await
            .expect_err("refused");
        assert!(
            upload.downcast_ref::<FrameTooLarge>().is_some(),
            "{upload:#}"
        );
        let text = upstream
            .request(
                "send_agent_message_request",
                json!({"text": "a".repeat(RELAY_CAP)}),
            )
            .await
            .expect_err("refused");
        assert!(text.downcast_ref::<FrameTooLarge>().is_some(), "{text:#}");

        drop(upstream);
        assert!(
            heard.next().await.is_none(),
            "nothing past the hello was sent"
        );
    }
}
