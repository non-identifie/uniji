//! A listener gated by paired devices: the pairing-code trade before any
//! upgrade, and an upgrade admitted by a device's own token.

use std::net::IpAddr;
use std::time::Duration;

use anyhow::{Context, Result, anyhow};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_tungstenite::WebSocketStream;

use crate::devices::{DeviceId, DeviceStore, Redemption};
use crate::http::{self, Replay, RequestHead};
use crate::listener_token::bearer;
use crate::serve::{REQUEST_DEADLINE, upgrade_after_head};

/// The path a pairing code is traded at for a device token.
pub const PAIR_PATH: &str = "/pair";

const MAX_TRADE_BYTES: usize = 4096;
/// Counted from the head's arrival; a trade body is at most [`MAX_TRADE_BYTES`].
const TRADE_BODY_DEADLINE: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
struct Trade {
    code: String,
    name: String,
}

#[derive(Serialize)]
struct TradedBody<'a> {
    token: &'a str,
}

#[derive(Serialize)]
struct RefusedBody {
    reason: RefusedReason,
}

#[derive(Serialize)]
#[serde(rename_all = "snake_case")]
enum RefusedReason {
    Refused,
    Expired,
}

/// `None` when the peer was answered over plain HTTP: a trade, a refusal, or a
/// request that is not an upgrade. Refused trades are counted against `source`: the
/// peer's address, or the visitor's address a tunnel reports for it.
///
/// # Errors
///
/// When the request does not arrive whole within the request deadline, the stream fails, or
/// the store cannot be read or written for a trade.
pub async fn upgrade_device<S>(
    stream: S,
    devices: &DeviceStore,
    source: IpAddr,
) -> Result<Option<(WebSocketStream<Replay<S>>, DeviceId)>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    upgrade_device_within(
        stream,
        devices,
        source,
        REQUEST_DEADLINE,
        TRADE_BODY_DEADLINE,
    )
    .await
}

/// The head and a trade's body each have a deadline, so a peer that trickles
/// either cannot hold a descriptor past them.
async fn upgrade_device_within<S>(
    mut stream: S,
    devices: &DeviceStore,
    source: IpAddr,
    head_deadline: Duration,
    body_deadline: Duration,
) -> Result<Option<(WebSocketStream<Replay<S>>, DeviceId)>>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let stalled = |deadline: Duration| anyhow!("no complete request within {deadline:?}");
    let Some(head) = tokio::time::timeout(head_deadline, http::read_head(&mut stream))
        .await
        .map_err(|_| stalled(head_deadline))??
    else {
        return Ok(None);
    };
    if is_trade(&head) {
        let read = tokio::time::timeout(body_deadline, read_trade(&mut stream, &head))
            .await
            .map_err(|_| stalled(body_deadline))??;
        // Past the deadline: a redemption cut short could still spend the code off-thread.
        let answer = match read {
            Ok(trade) => redeem(trade, devices, source).await?,
            Err(refusal) => refusal,
        };
        stream.write_all(&answer).await?;
        stream.shutdown().await?;
        return Ok(None);
    }
    let presented = presented_token(&head);
    let admitted = match presented {
        Some(token) => off_thread(devices, move |devices| Ok(devices.admit(&token))).await?,
        None => None,
    };
    upgrade_after_head(stream, head, |_| admitted).await
}

fn is_trade(head: &RequestHead) -> bool {
    head.method_and_target()
        .is_some_and(|(method, target)| method.eq_ignore_ascii_case("POST") && target == PAIR_PATH)
}

fn presented_token(head: &RequestHead) -> Option<String> {
    head.header("authorization")
        .and_then(bearer)
        .filter(|token| !token.is_empty())
        .map(str::to_string)
}

/// The trade a request asks for, or the answer refusing it.
async fn read_trade<S: AsyncRead + Unpin>(
    stream: &mut S,
    head: &RequestHead,
) -> Result<Result<Asked, Vec<u8>>> {
    if head.header("origin").is_some() {
        return Ok(Err(http::status_response(403, "Forbidden")));
    }
    if !is_json(head) {
        return Ok(Err(http::status_response(415, "Unsupported Media Type")));
    }
    let Some(length) = head
        .header("content-length")
        .and_then(|value| value.parse::<usize>().ok())
    else {
        return Ok(Err(http::status_response(400, "Bad Request")));
    };
    if length > MAX_TRADE_BYTES {
        return Ok(Err(http::status_response(413, "Content Too Large")));
    }
    let mut body = head.body_prefix().to_vec();
    body.truncate(length);
    if body.len() < length {
        let mut rest = vec![0; length - body.len()];
        stream
            .read_exact(&mut rest)
            .await
            .context("reading the pairing request")?;
        body.extend_from_slice(&rest);
    }
    let Ok(trade) = serde_json::from_slice(&body) else {
        return Ok(Err(http::status_response(400, "Bad Request")));
    };
    Ok(Ok(Asked {
        trade,
        replacing: presented_token(head),
    }))
}

struct Asked {
    trade: Trade,
    replacing: Option<String>,
}

async fn redeem(
    Asked {
        trade: Trade { code, name },
        replacing,
    }: Asked,
    devices: &DeviceStore,
    source: IpAddr,
) -> Result<Vec<u8>> {
    let redeemed = off_thread(devices, move |devices| {
        devices.trade(&code, &name, replacing.as_deref(), source)
    })
    .await?;
    Ok(match redeemed {
        Redemption::Token(token) => http::response(
            200,
            "OK",
            "application/json",
            &serde_json::to_vec(&TradedBody { token: &token })?,
        ),
        Redemption::Refused => {
            tracing::warn!(%source, "pairing code refused");
            refused(RefusedReason::Refused)?
        }
        Redemption::Expired => {
            tracing::warn!(%source, "pairing code expired");
            refused(RefusedReason::Expired)?
        }
        Redemption::Throttled => {
            // A throttled source can send these without limit, so they stay out of the warn log.
            tracing::debug!(%source, "pairing trade throttled");
            http::response(
                429,
                "Too Many Requests",
                "text/plain; charset=utf-8",
                b"too many refused pairing codes; try again in a few minutes\n",
            )
        }
    })
}

fn refused(reason: RefusedReason) -> Result<Vec<u8>> {
    Ok(http::response(
        401,
        "Unauthorized",
        "application/json",
        &serde_json::to_vec(&RefusedBody { reason })?,
    ))
}

/// A browser can send `text/plain` cross-origin without a preflight; `application/json`
/// forces one, which the listener never answers.
fn is_json(head: &RequestHead) -> bool {
    head.header("content-type").is_some_and(|value| {
        value
            .split(';')
            .next()
            .is_some_and(|media| media.trim().eq_ignore_ascii_case("application/json"))
    })
}

/// The store locks and reads a file, which must not stall the runtime.
async fn off_thread<T: Send + 'static>(
    devices: &DeviceStore,
    work: impl FnOnce(&DeviceStore) -> Result<T> + Send + 'static,
) -> Result<T> {
    let devices = devices.clone();
    tokio::task::spawn_blocking(move || work(&devices))
        .await
        .context("the paired-device store's thread")?
}

#[cfg(test)]
mod tests {
    use futures::StreamExt as _;
    use tokio::io::DuplexStream;
    use tokio_tungstenite::tungstenite::client::IntoClientRequest as _;

    use std::net::Ipv4Addr;
    use std::time::Duration;

    use super::*;
    use crate::devices::{DEVICES_FILE, PAIR_FAILURE_LIMIT};

    const HERE: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);
    const STRANGER: IpAddr = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));

    fn store() -> (tempfile::TempDir, DeviceStore) {
        let dir = tempfile::tempdir().expect("tempdir");
        let store = DeviceStore::open(&dir.path().join(DEVICES_FILE)).expect("opens");
        (dir, store)
    }

    async fn exchange(store: &DeviceStore, request: &[u8]) -> String {
        exchange_from(store, HERE, request).await
    }

    /// Writes `request` to a fresh connection from `source` and returns the whole answer.
    async fn exchange_from(store: &DeviceStore, source: IpAddr, request: &[u8]) -> String {
        let (server, mut client) = tokio::io::duplex(16 * 1024);
        let serving = tokio::spawn({
            let store = store.clone();
            async move {
                upgrade_device(server, &store, source)
                    .await
                    .map(|up| up.is_some())
            }
        });
        client.write_all(request).await.expect("writes");
        let mut answer = String::new();
        client.read_to_string(&mut answer).await.expect("reads");
        assert!(!serving.await.expect("joins").expect("serves"));
        answer
    }

    fn trade(body: &str, bearer: Option<&str>) -> Vec<u8> {
        let auth = bearer.map_or(String::new(), |token| {
            format!("Authorization: Bearer {token}\r\n")
        });
        format!(
            "POST /pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n{auth}\
             Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    fn code_body(code: &str) -> String {
        serde_json::json!({ "code": code, "name": "phone" }).to_string()
    }

    fn token_of(answer: &str) -> String {
        let body = answer.split("\r\n\r\n").nth(1).expect("a body");
        let value: serde_json::Value = serde_json::from_str(body).expect("json");
        value["token"].as_str().expect("a token").to_string()
    }

    async fn websocket(store: &DeviceStore, token: &str) -> (Option<DeviceId>, Option<String>) {
        let (server, client) = tokio::io::duplex(16 * 1024);
        let serving = tokio::spawn({
            let store = store.clone();
            async move {
                upgrade_device::<DuplexStream>(server, &store, HERE)
                    .await
                    .map(|up| up.map(|(_, id)| id))
            }
        });
        let mut request = "ws://x/".into_client_request().expect("a request");
        request.headers_mut().insert(
            "authorization",
            format!("Bearer {token}").parse().expect("a header"),
        );
        let refused = match tokio_tungstenite::client_async(request, client).await {
            Ok((mut socket, _)) => {
                let _ = socket.close(None).await;
                let _ = socket.next().await;
                None
            }
            Err(error) => Some(error.to_string()),
        };
        (serving.await.expect("joins").expect("serves"), refused)
    }

    #[tokio::test]
    async fn a_trade_answers_a_token_once() {
        let (_dir, store) = store();
        let code = store.mint_code().expect("mints");
        let first = exchange(&store, &trade(&code_body(&code), None)).await;
        assert!(first.starts_with("HTTP/1.1 200 "), "{first}");
        let token = token_of(&first);
        assert_eq!(token.len(), 64);
        let second = exchange(&store, &trade(&code_body(&code), None)).await;
        assert!(second.starts_with("HTTP/1.1 401 "), "{second}");
    }

    #[tokio::test]
    async fn a_refused_trade_says_whether_the_code_expired() {
        let (_dir, store) = store();
        let code = store.mint_code().expect("mints");
        let later = store.clone().with_clock(|| {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("after the epoch");
            (now + crate::devices::CODE_LIFETIME).as_secs()
        });
        for (code, reason) in [(code.as_str(), "expired"), ("NOTACODE00", "refused")] {
            let answer = exchange(&later, &trade(&code_body(code), None)).await;
            assert!(answer.starts_with("HTTP/1.1 401 "), "{answer}");
            let body = answer.split("\r\n\r\n").nth(1).expect("a body");
            assert_eq!(body, format!(r#"{{"reason":"{reason}"}}"#));
        }
    }

    #[tokio::test]
    async fn a_traded_token_upgrades() {
        let (_dir, store) = store();
        let code = store.mint_code().expect("mints");
        let token = token_of(&exchange(&store, &trade(&code_body(&code), None)).await);
        let (admitted, refused) = websocket(&store, &token).await;
        assert_eq!(refused, None);
        assert_eq!(admitted, Some(store.list().expect("lists")[0].id.clone()));
    }

    #[tokio::test]
    async fn an_unknown_token_is_refused_before_the_upgrade() {
        let (_dir, store) = store();
        store.provision("phone", "real").expect("provisions");
        let answer = exchange(
            &store,
            b"GET / HTTP/1.1\r\nHost: x\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
              Authorization: Bearer fake\r\n\r\n",
        )
        .await;
        assert!(answer.starts_with("HTTP/1.1 401 "), "{answer}");
    }

    #[tokio::test]
    async fn a_trade_carrying_a_device_token_replaces_that_device() {
        let (_dir, store) = store();
        store.provision("phone", "old").expect("provisions");
        let code = store.mint_code().expect("mints");
        let answer = exchange(&store, &trade(&code_body(&code), Some("old"))).await;
        let token = token_of(&answer);
        assert_eq!(store.list().expect("lists").len(), 1);
        assert_eq!(store.admit("old"), None);
        assert!(store.admit(&token).is_some());
    }

    #[tokio::test]
    async fn an_oversized_or_unframed_trade_is_refused() {
        let (_dir, store) = store();
        let oversized = exchange(
            &store,
            b"POST /pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
              Content-Length: 5000\r\n\r\n",
        )
        .await;
        assert!(oversized.starts_with("HTTP/1.1 413 "), "{oversized}");
        let unframed = exchange(
            &store,
            b"POST /pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\r\n",
        )
        .await;
        assert!(unframed.starts_with("HTTP/1.1 400 "), "{unframed}");
        let garbage = exchange(&store, &trade("x", None)).await;
        assert!(garbage.starts_with("HTTP/1.1 400 "), "{garbage}");
    }

    async fn dropped_at_the_deadline(request: &[u8]) {
        let quick = Duration::from_millis(50);
        dropped_within(request, quick, quick).await;
    }

    async fn dropped_within(request: &[u8], head: Duration, body: Duration) {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let (_dir, store) = store();
        let (server, mut client) = tokio::io::duplex(16 * 1024);
        client.write_all(request).await.expect("writes");
        let refused = upgrade_device_within(server, &store, HERE, head, body).await;
        assert!(refused.is_err(), "a stalled peer was kept waiting");
        let mut rest = Vec::new();
        let closed =
            tokio::time::timeout(Duration::from_secs(2), client.read_to_end(&mut rest)).await;
        assert!(matches!(closed, Ok(Ok(0))), "the connection was left open");
    }

    #[tokio::test]
    async fn a_peer_that_sends_no_request_is_dropped_at_the_deadline() {
        dropped_at_the_deadline(b"").await;
    }

    #[tokio::test]
    async fn a_trade_whose_body_never_arrives_is_dropped_at_the_deadline() {
        dropped_at_the_deadline(
            b"POST /pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
              Content-Length: 40\r\n\r\n{\"code\"",
        )
        .await;
    }

    #[tokio::test]
    async fn a_trade_body_has_a_deadline_of_its_own_shorter_than_the_heads() {
        const { assert!(TRADE_BODY_DEADLINE.as_secs() < REQUEST_DEADLINE.as_secs()) };
        let started = tokio::time::Instant::now();
        dropped_within(
            b"POST /pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
              Content-Length: 40\r\n\r\n{\"code\"",
            Duration::from_secs(30),
            Duration::from_millis(50),
        )
        .await;
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "the body waited on the head's deadline"
        );
    }

    #[tokio::test]
    async fn a_trade_read_in_time_is_answered_after_a_slow_redemption() {
        let (dir, store) = store();
        let code = store.mint_code().expect("mints");
        let held = std::fs::OpenOptions::new()
            .write(true)
            .open(dir.path().join("devices.lock"))
            .expect("opens the lock");
        held.lock().expect("locks");
        let (server, mut client) = tokio::io::duplex(16 * 1024);
        client
            .write_all(&trade(&code_body(&code), None))
            .await
            .expect("writes");
        let serving = tokio::spawn({
            let store = store.clone();
            async move {
                let quick = Duration::from_millis(50);
                upgrade_device_within(server, &store, HERE, quick, quick).await
            }
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(held);

        let mut answer = String::new();
        client.read_to_string(&mut answer).await.expect("reads");
        assert!(serving.await.expect("joins").is_ok());
        assert!(answer.starts_with("HTTP/1.1 200 "), "{answer}");
        assert!(store.admit(&token_of(&answer)).is_some());
    }

    #[tokio::test]
    async fn a_source_past_the_failure_limit_is_answered_429_while_another_still_pairs() {
        let (_dir, store) = store();
        let wrong = trade(&code_body("NOTACODE00"), None);
        for _ in 0..PAIR_FAILURE_LIMIT {
            let refused = exchange_from(&store, STRANGER, &wrong).await;
            assert!(refused.starts_with("HTTP/1.1 401 "), "{refused}");
        }
        let good = trade(&code_body(&store.mint_code().expect("mints")), None);
        let throttled = exchange_from(&store, STRANGER, &good).await;
        assert!(throttled.starts_with("HTTP/1.1 429 "), "{throttled}");
        assert!(store.list().expect("lists").is_empty());
        let traded = exchange(&store, &good).await;
        assert!(traded.starts_with("HTTP/1.1 200 "), "{traded}");
    }

    #[tokio::test]
    async fn a_get_on_pair_is_not_a_trade() {
        let (_dir, store) = store();
        store.mint_code().expect("mints");
        let answer = exchange(&store, b"GET /pair HTTP/1.1\r\nHost: x\r\n\r\n").await;
        assert!(answer.starts_with("HTTP/1.1 426 "), "{answer}");
        assert!(store.list().expect("lists").is_empty());
    }

    fn browser_trade(body: &str, extra: &str) -> Vec<u8> {
        format!(
            "POST /pair HTTP/1.1\r\nHost: 127.0.0.1\r\n{extra}Content-Length: {}\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    #[tokio::test]
    async fn browser_trades_are_refused_without_spending_the_throttle() {
        let (_dir, store) = store();
        let bad = code_body("NOTACODE00");
        for _ in 0..crate::devices::PAIR_FAILURE_LIMIT {
            let refused = exchange(
                &store,
                &browser_trade(
                    &bad,
                    "Origin: https://example.invalid\r\nContent-Type: text/plain\r\n",
                ),
            )
            .await;
            assert!(refused.starts_with("HTTP/1.1 403 "), "{refused}");
        }
        let code = store.mint_code().expect("mints");
        let traded = exchange(&store, &trade(&code_body(&code), None)).await;
        assert!(traded.starts_with("HTTP/1.1 200 "), "{traded}");
    }

    #[tokio::test]
    async fn an_origin_or_a_non_json_type_alone_refuses_a_trade() {
        let (_dir, store) = store();
        let code = store.mint_code().expect("mints");
        let body = code_body(&code);
        let with_origin = exchange(
            &store,
            &browser_trade(
                &body,
                "Origin: http://127.0.0.1\r\nContent-Type: application/json\r\n",
            ),
        )
        .await;
        assert!(with_origin.starts_with("HTTP/1.1 403 "), "{with_origin}");
        for extra in ["Content-Type: text/plain\r\n", ""] {
            let untyped = exchange(&store, &browser_trade(&body, extra)).await;
            assert!(untyped.starts_with("HTTP/1.1 415 "), "{untyped}");
        }
        let charset = exchange(
            &store,
            &browser_trade(&body, "Content-Type: Application/JSON; charset=utf-8\r\n"),
        )
        .await;
        assert!(charset.starts_with("HTTP/1.1 200 "), "{charset}");
    }
}
