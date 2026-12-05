//! `uniji connect` end to end: the far client's own handshake reaches the
//! daemon through the splice, and a missing daemon is named, never started.

use crate::common;

use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt as _, AsyncWriteExt as _, BufReader};
use uniji_daemon::proxy::TraceLog;
use uniji_daemon::testing::stub_runner;
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt as _};

const WITHIN: Duration = Duration::from_secs(10);

#[tokio::test]
async fn the_far_clients_initialize_reaches_the_daemon_through_it() {
    let daemon = common::start_daemon(stub_runner(
        "stub-session",
        None,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    ))
    .await;
    let (client_out, splice_in) = tokio::io::duplex(64);
    let (splice_out, client_in) = tokio::io::duplex(64);
    let instance = daemon.instance.clone();
    let spliced =
        tokio::spawn(
            async move { uniji_cli::connect::splice(&instance, splice_in, splice_out).await },
        );

    let mut client_out = client_out;
    let mut replies = BufReader::new(client_in).lines();
    let initialize = InitializeRequest::uniji_client(Implementation::new("far-client", "0"));
    let request = json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": initialize});
    client_out
        .write_all(format!("{request}\n").as_bytes())
        .await
        .expect("writes");
    let reply = tokio::time::timeout(WITHIN, replies.next_line())
        .await
        .expect("the daemon answers in time")
        .expect("reads")
        .expect("a line");
    let reply: Value = serde_json::from_str(&reply).expect("one JSON message per line");
    assert_eq!(reply["id"], 1, "{reply}");
    assert_eq!(reply["result"]["info"]["name"], "uniji-daemon", "{reply}");

    drop(client_out);
    tokio::time::timeout(WITHIN, spliced)
        .await
        .expect("the splice ends with its input")
        .expect("joins")
        .expect("ends cleanly");
}

#[tokio::test]
async fn with_no_daemon_and_no_supervisor_it_names_the_service_and_starts_none() {
    let dir = tempfile::tempdir().expect("temp dir");
    let instance = uniji_config::Instance::at(dir.path().join("data"));

    let refused = uniji_cli::connect::splice(&instance, tokio::io::empty(), tokio::io::sink())
        .await
        .expect_err("nothing listens");

    assert!(
        format!("{refused:#}").contains("uniji-service install"),
        "{refused:#}"
    );
    assert!(!instance.socket().exists(), "no daemon was started");
}
