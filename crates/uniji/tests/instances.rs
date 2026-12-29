//! Two daemons on two data directories are two Uniji instances.

#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use uniji_config::Instance;
use uniji_daemon::session_file::{Record, SessionHeader, transcript_file_name};
use uniji_protocol::envelope::Envelope;
use uniji_protocol::initialize::Implementation;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ListSessionsRequest, ListSessionsResponse};

struct Daemon(Child);

impl Drop for Daemon {
    fn drop(&mut self) {
        crate::support::stop(&mut self.0);
    }
}

fn start(home: &Path, instance: &Instance) -> Daemon {
    let child = Command::new(env!("CARGO_BIN_EXE_uniji"))
        .args(["daemon", "--agent", "stub=/usr/bin/true", "--data-dir"])
        .arg(instance.data_dir())
        .current_dir(home)
        .env("HOME", home)
        .env("XDG_CONFIG_HOME", home.join("config"))
        .env("UNIJI_INSTANCE", "ignored-beside-a-data-dir")
        .env_remove("RUST_LOG")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .spawn()
        .expect("spawns the daemon");
    Daemon(child)
}

fn seed_session(instance: &Instance, session_id: &str) {
    let header = Record::Header(SessionHeader {
        version: uniji_daemon::stored::FORMAT_VERSION,
        session_id: session_id.to_string(),
        label: "Session 1".to_string(),
        label_n: 1,
        adapter: "stub".to_string(),
        generation: 1,
        created_at: 1_700_000_000,
        acp_session_id: Some("acp-1".to_string()),
        cwd: None,
        worktree: None,
        repo: None,
        notify: true,
        scripted: false,
        unattended: false,
        parent: None,
        origin: None,
        inherits_through: None,
        unfinished_turn: None,
        subagent: false,
    });
    let sessions = instance.sessions_dir();
    std::fs::create_dir_all(&sessions).expect("a sessions directory");
    let line = serde_json::to_string(&header).expect("serializes") + "\n";
    std::fs::write(sessions.join(transcript_file_name(session_id)), line).expect("seeds");
}

async fn listed(instance: &Instance) -> Vec<String> {
    let mut connection = None;
    for _ in 0..200 {
        if let Ok(Some(found)) = uniji_client::daemon::connect_existing(
            &instance.socket(),
            &Implementation::new("test", "0"),
        )
        .await
        {
            connection = Some(found);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let mut connection = connection
        .unwrap_or_else(|| panic!("no daemon came up at {}", instance.socket().display()));
    let (id, _) = connection
        .writer
        .send(ClientRequest::ListSessions(ListSessionsRequest::default()))
        .await
        .expect("sends");
    while let Some(line) = connection.lines.next_line().await.expect("reads") {
        if let Ok(Envelope::Response {
            id: Some(answered),
            payload: uniji_protocol::envelope::ResponsePayload::Result(result),
        }) = serde_json::from_str::<Envelope>(&line)
            && answered == id
        {
            let list: ListSessionsResponse = serde_json::from_value(result).expect("a list");
            return list.sessions.into_iter().map(|s| s.id).collect();
        }
    }
    panic!("the daemon hung up before answering");
}

#[tokio::test]
async fn neither_instance_lists_the_other_s_sessions() {
    let home = tempfile::tempdir().expect("tempdir");
    let a = Instance::at(home.path().join("a"));
    let b = Instance::at(home.path().join("b"));
    seed_session(&a, "stub:1:acp-a");
    seed_session(&b, "stub:1:acp-b");

    let _a = start(home.path(), &a);
    let _b = start(home.path(), &b);

    assert_eq!(listed(&a).await, ["stub:1:acp-a"]);
    assert_eq!(listed(&b).await, ["stub:1:acp-b"]);
}
