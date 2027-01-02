//! The `initialize` a CLI verb sends names the binary's release, not a library's.

use tokio::io::{AsyncBufReadExt as _, BufReader};
use tokio::net::UnixListener;

use uniji_cli::session;

#[tokio::test]
async fn a_verb_announces_the_binarys_version() {
    let dir = tempfile::tempdir().expect("temp dir");
    let socket = dir.path().join("daemon.sock");
    let listener = UnixListener::bind(&socket).expect("binds");
    let daemon = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("a client connects");
        let mut lines = BufReader::new(stream).lines();
        lines
            .next_line()
            .await
            .expect("reads")
            .expect("a request line")
    });

    let _ = session::list(
        &socket,
        &session::Filters::default(),
        false,
        &mut Vec::new(),
        &mut Vec::new(),
    )
    .await;

    let request: serde_json::Value =
        serde_json::from_str(&daemon.await.expect("the fake daemon ends")).expect("JSON");
    assert_eq!(request["method"], "initialize");
    assert_eq!(request["params"]["info"]["name"], "uniji-cli");
    assert_eq!(
        request["params"]["info"]["version"],
        env!("CARGO_PKG_VERSION")
    );
}
