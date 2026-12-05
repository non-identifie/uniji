//! `uniji agent-host list` end to end: a host read with no daemon running.

use uniji_cli::list;
use uniji_daemon::testing::HostedStub;

#[tokio::test]
async fn list_reads_hosts_with_the_daemon_stopped() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hosts = dir.path().join("hosts");
    let _host = HostedStub::start(&hosts, "stub", 3, None);

    let mut out = Vec::new();
    list::run(&hosts, false, &mut out)
        .await
        .expect("the hosts answer");
    let out = String::from_utf8(out).expect("UTF-8");
    assert!(out.contains("stub.3"), "{out}");
    assert!(out.contains("orphan"), "{out}");
}

#[tokio::test]
async fn list_as_json_names_each_host_and_its_state() {
    let dir = tempfile::tempdir().expect("tempdir");
    let hosts = dir.path().join("hosts");
    let _host = HostedStub::start(&hosts, "stub", 3, None);

    let mut out = Vec::new();
    list::run(&hosts, true, &mut out)
        .await
        .expect("the hosts answer");
    let printed: serde_json::Value = serde_json::from_slice(&out).expect("one JSON document");
    let host = &printed["hosts"][0];
    assert_eq!(host["state"], "answered", "{printed}");
    assert_eq!(host["name"], "stub.3", "{printed}");
    assert_eq!(host["agent"], "stub", "{printed}");
    assert_eq!(host["attached"], false, "{printed}");
}
