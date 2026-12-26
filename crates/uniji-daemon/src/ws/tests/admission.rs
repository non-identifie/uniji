//! What a peer may hold before it is admitted.

use super::*;

async fn serve_limited(limits: Limits) -> (SocketAddr, tempfile::TempDir) {
    let (state, _events) = harness(vec![("stub".to_string(), crate::testing::failing_runner())]);
    let listener = bind(([127, 0, 0, 1], 0).into()).await.expect("a free port");
    let addr = listener.local_addr().expect("bound addr");
    let dir = tempfile::tempdir().expect("temp dir");
    tokio::spawn(accept_connections(
        listener,
        state,
        Some(test_devices(dir.path())),
        limits,
    ));
    (addr, dir)
}

async fn closed_within(stream: &mut TcpStream, budget: Duration) -> bool {
    let mut rest = Vec::new();
    matches!(
        tokio::time::timeout(budget, stream.read_to_end(&mut rest)).await,
        Ok(Ok(_) | Err(_))
    )
}

#[tokio::test]
async fn a_connection_past_the_pending_cap_is_closed_and_a_slot_frees_on_admission() {
    let (addr, _dir) = serve_limited(Limits {
        pending: 2,
        ..Limits::default()
    })
    .await;
    let mut silent = Vec::new();
    for _ in 0..2 {
        silent.push(TcpStream::connect(addr).await.expect("connects"));
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut over = TcpStream::connect(addr).await.expect("connects");
    assert!(
        closed_within(&mut over, Duration::from_secs(2)).await,
        "a connection past the cap was kept"
    );
    assert!(
        !closed_within(&mut silent[0], Duration::from_millis(200)).await,
        "a connection under the cap was closed"
    );

    drop(silent.pop());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let mut ws = Client::Ws(Box::new(connect_ws(addr).await));
    ws.initialize(1).await;
    let mut next = Client::Ws(Box::new(connect_ws(addr).await));
    next.initialize(1).await;
}

async fn stalled_trade_forwarded_for(addr: SocketAddr, forwarded_for: &str) -> TcpStream {
    let mut stream = TcpStream::connect(addr).await.expect("connects");
    let head = format!(
        "POST /pair HTTP/1.1\r\nHost: h\r\nX-Forwarded-For: {forwarded_for}\r\n\
         Content-Type: application/json\r\nContent-Length: 40\r\n\r\n"
    );
    stream.write_all(head.as_bytes()).await.expect("writes");
    stream
}

#[tokio::test]
async fn a_forwarded_source_at_its_share_is_refused_while_another_is_served() {
    let (addr, _dir) = serve_limited(Limits {
        per_source: 2,
        ..Limits::default()
    })
    .await;
    let mut held = Vec::new();
    for _ in 0..2 {
        held.push(stalled_trade_forwarded_for(addr, "203.0.113.7").await);
    }
    tokio::time::sleep(Duration::from_millis(100)).await;

    let mut over = stalled_trade_forwarded_for(addr, "198.51.100.1, 203.0.113.7").await;
    assert!(
        closed_within(&mut over, Duration::from_secs(2)).await,
        "a source past its share was kept"
    );
    assert!(
        !closed_within(&mut held[0], Duration::from_millis(200)).await,
        "a source within its share was closed"
    );
    let other = connect_ws_with(addr, Some(TEST_TOKEN), Some("203.0.113.8"))
        .await
        .expect("another source's handshake completes");
    Client::Ws(Box::new(other)).initialize(1).await;
}

#[tokio::test]
async fn an_upgraded_connection_that_never_initializes_is_closed_at_the_deadline() {
    let (addr, _dir) = serve_limited(Limits {
        initialize: Duration::from_millis(100),
        ..Limits::default()
    })
    .await;
    let mut idle = connect_ws(addr).await;
    let ended = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            match idle.next().await {
                None | Some(Err(_) | Ok(Message::Close(_))) => break,
                Some(Ok(_)) => {}
            }
        }
    })
    .await;
    assert!(ended.is_ok(), "an idle upgraded connection was kept");

    let mut prompt = Client::Ws(Box::new(connect_ws(addr).await));
    prompt.initialize(1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    prompt.request(2, method::LIST_SESSIONS, json!({})).await;
    let (id, _) = prompt.next_response().await;
    assert_eq!(id, Some(RequestId::Number(2)));
}
