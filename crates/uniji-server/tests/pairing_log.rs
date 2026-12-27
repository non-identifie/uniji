//! The pairing log, alone in its binary: tracing caches whether a callsite is enabled, and a
//! parallel test registering the same callsite with no subscriber races that cache.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use uniji_server::devices::{CODE_LIFETIME, DEVICES_FILE, DeviceStore};
use uniji_server::pair::upgrade_device;

const STRANGER: IpAddr = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 7));

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Captured {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

async fn trade_from(store: &DeviceStore, source: IpAddr, code: &str) -> String {
    let body = format!(r#"{{"code":"{code}","name":"phone"}}"#);
    let request = format!(
        "POST /pair HTTP/1.1\r\nHost: x\r\nContent-Type: application/json\r\n\
         Content-Length: {}\r\n\r\n{body}",
        body.len()
    );
    let (server, mut client) = tokio::io::duplex(16 * 1024);
    let serving = tokio::spawn({
        let store = store.clone();
        async move { upgrade_device(server, &store, source).await.map(|_| ()) }
    });
    client.write_all(request.as_bytes()).await.expect("writes");
    let mut answer = String::new();
    client.read_to_string(&mut answer).await.expect("reads");
    serving.await.expect("joins").expect("serves");
    answer
}

#[tokio::test]
async fn a_refused_expired_or_throttled_trade_is_logged_with_its_source() {
    let captured = Captured::default();
    let writer = captured.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_ansi(false)
        .without_time()
        .with_max_level(tracing::Level::DEBUG)
        .with_writer(move || writer.clone())
        .finish();
    let _guard = tracing::subscriber::set_default(subscriber);
    let dir = tempfile::tempdir().expect("tempdir");
    let store = DeviceStore::open(&dir.path().join(DEVICES_FILE)).expect("opens");

    let expired = store.clone().with_clock(|| 1).mint_code().expect("mints");
    let store = store.with_clock(|| 1 + CODE_LIFETIME.as_secs());
    let answer = trade_from(&store, STRANGER, &expired).await;
    assert!(answer.starts_with("HTTP/1.1 401 "), "{answer}");

    let mut refused = 0;
    loop {
        let answer = trade_from(&store, STRANGER, "NOTACODE00").await;
        if answer.starts_with("HTTP/1.1 429 ") {
            break;
        }
        assert!(answer.starts_with("HTTP/1.1 401 "), "{answer}");
        refused += 1;
    }

    let log = String::from_utf8(captured.0.lock().expect("log").clone()).expect("utf-8");
    let from_stranger = |event: &str| {
        log.lines()
            .filter(|line| line.contains(event) && line.contains("source=203.0.113.7"))
            .count()
    };
    assert!(refused > 0);
    assert_eq!(from_stranger("WARN"), refused + 1, "{log}");
    assert_eq!(from_stranger("pairing code refused"), refused, "{log}");
    assert_eq!(from_stranger("pairing code expired"), 1, "{log}");
    assert_eq!(from_stranger("pairing trade throttled"), 1, "{log}");
}
