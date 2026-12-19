use futures::channel::mpsc;
use serde_json::json;
use tokio_tungstenite::tungstenite::{Error, Message};
use uniji_protocol::backend::BackendLink;

use crate::upstream::{Hello, Upstream};

#[tokio::test(start_paused = true)]
async fn the_link_reads_live_until_paseo_stops_and_then_down() {
    let (paseo, stream) = mpsc::unbounded();
    let server_info = json!({"type": "session", "message": {"type": "status", "payload": {
        "status": "server_info",
    }}});
    paseo
        .unbounded_send(Ok::<_, Error>(Message::text(server_info.to_string())))
        .expect("open");
    let hello = Hello {
        client_id: "client-test".into(),
        client_type: "mobile",
        password: None,
    };
    let (upstream, _pushes, _info) =
        Upstream::connect_over(futures::sink::drain(), stream, &hello, None, None)
            .await
            .expect("connects");
    let mut reader = upstream.link.reader();
    assert_eq!(reader.borrow().link, BackendLink::Live);

    drop(paseo);
    reader.changed().await.expect("moves");
    let link = reader.borrow().clone();
    assert_eq!(link.link, BackendLink::Down);
    assert!(link.reason.is_some());
}
