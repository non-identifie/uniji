//! What the translators' tests share with this crate's: fixtures, a served client, and the
//! protocol cases they share.

pub mod cases;
mod client;

pub use client::ServedClient;

use percent_encoding::percent_decode_str;
use tokio::io::{AsyncRead, AsyncReadExt as _};

use crate::http::RequestHead;

/// The body behind `head`: `Content-Length` bytes of it, or fewer when `stream` ends or fails first.
pub async fn read_body<S: AsyncRead + Unpin>(head: &RequestHead, stream: &mut S) -> Vec<u8> {
    let wanted = head
        .header("content-length")
        .and_then(|length| length.parse().ok())
        .unwrap_or(0);
    let mut body = head.body_prefix().to_vec();
    while body.len() < wanted {
        let mut chunk = [0u8; 1024];
        match stream.read(&mut chunk).await {
            Ok(0) | Err(_) => break,
            Ok(count) => body.extend_from_slice(&chunk[..count]),
        }
    }
    body
}

/// `text` with its percent escapes decoded, any byte that is not UTF-8 replaced.
pub fn percent_decoded(text: &str) -> String {
    percent_decode_str(text).decode_utf8_lossy().into_owned()
}

/// A `pi` provider's model list as a translator hands it to [`crate::model_ladder`]: tiered first.
pub const PI_MODELS_TIERED: &str = include_str!("../tests/fixtures/pi-models-tiered.json");
