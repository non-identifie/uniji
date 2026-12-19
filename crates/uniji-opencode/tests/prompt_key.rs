//! A keyed `session/prompt` retried after the session's transcript was read again.
//! <https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt>

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{
    AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, Lines, ReadHalf, WriteHalf,
};
use uniji_opencode::Hub;
use uniji_opencode::testing::FakeOpenCode;
use uniji_protocol::entry::EntryBody;
use uniji_protocol::initialize::{InitializeRequest, InitializeRequestExt as _};
use uniji_protocol::session::{
    ArchiveSessionRequest, OpenSessionRequest, OpenSessionResponse, ResumeSessionRequest,
};
use uniji_server::snapshot::SnapshotHold;
use uniji_server::transport::{ByteLines, ByteSink};

use crate::common::connected;

const SESSION: &str = "ses_1";
const KEY: &str = "0c4ab1f2-the-key";
const SOON: Duration = Duration::from_secs(10);

struct Peer {
    lines: Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
    next_id: u64,
}

impl Peer {
    async fn served(hub: Arc<Hub>) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (read, write) = tokio::io::split(server);
        tokio::spawn(uniji_server::serve::session(
            ByteLines::new(read),
            ByteSink(write),
            hub,
        ));
        let (read, write) = tokio::io::split(client);
        let mut peer = Self {
            lines: BufReader::new(read).lines(),
            write,
            next_id: 0,
        };
        let initialize = InitializeRequest::uniji_client(
            uniji_protocol::initialize::Implementation::new("key-test", "0.0.0"),
        );
        let initialized = peer
            .call(
                "initialize",
                serde_json::to_value(initialize).expect("encodes"),
            )
            .await;
        assert!(initialized.get("result").is_some(), "{initialized}");
        peer
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        self.next_id += 1;
        let id = self.next_id;
        let request = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.write
            .write_all(format!("{request}\n").as_bytes())
            .await
            .expect("writes");
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .unwrap_or_else(|_| panic!("no answer to {method}"))
                .expect("reads")
                .expect("open");
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame["id"] == id && frame.get("method").is_none() {
                return frame;
            }
        }
    }

    /// Makes the session active on the peer's connection, as a client must before prompting it.
    async fn resumed(&mut self) {
        let resumed = self
            .call("session/resume", json!({"sessionId": SESSION}))
            .await;
        assert!(resumed.get("result").is_some(), "{resumed}");
    }

    async fn prompted(&mut self, key: &str) -> String {
        let answer = self
            .call(
                "session/prompt",
                json!({
                    "sessionId": SESSION,
                    "prompt": [{"type": "text", "text": "go"}],
                    "idempotencyKey": key,
                }),
            )
            .await;
        answer["result"]["messageId"]
            .as_str()
            .unwrap_or_else(|| panic!("inserted: {answer}"))
            .to_string()
    }
}

async fn message_ids(hub: &Hub) -> Vec<String> {
    let reply = hub
        .open_session(
            OpenSessionRequest {
                session_id: SESSION.into(),
                limit: None,
            },
            &SnapshotHold::none(),
        )
        .await
        .expect("opened");
    let opened: OpenSessionResponse = serde_json::from_value(reply).expect("an opened session");
    opened
        .transcript
        .iter()
        .filter_map(|entry| match &entry.body {
            EntryBody::UserMessage(message) => Some(message.message_id.to_string()),
            _ => None,
        })
        .collect()
}

async fn followed() -> (FakeOpenCode, Arc<Hub>) {
    let (fake, hub) = connected().await;
    hub.set_reconnect_delay(Duration::from_millis(20));
    fake.set_messages(SESSION, Vec::new());
    message_ids(&hub).await;
    for _ in 0..200 {
        if fake.event_streams() == 1 {
            return (fake, hub);
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("timed out waiting for the event stream");
}

#[tokio::test]
async fn a_retry_after_the_session_is_read_again_names_a_message_of_its_transcript() {
    let (fake, hub) = followed().await;
    let mut peer = Peer::served(Arc::clone(&hub)).await;
    peer.resumed().await;
    peer.prompted(KEY).await;
    for stored in [
        json!({"id": "msg_sent_1", "type": "user", "text": "go", "time": {"created": 1}}),
        json!({"id": "msg_done_1", "type": "idle", "outcome": "succeeded", "time": {"created": 2}}),
    ] {
        fake.push_message(SESSION, stored);
    }
    hub.archive(ArchiveSessionRequest::new(SESSION))
        .await
        .expect("closed");
    hub.resume(ResumeSessionRequest {
        system_prompt: None,
        mcp_servers: None,
        additional_directories: None,
        session_id: SESSION.into(),
        replay_from: None,
        config_options: Vec::new(),
    })
    .await
    .expect("reopened");

    let retried = peer.prompted(KEY).await;

    let reopened = message_ids(&hub).await;
    assert!(
        reopened.contains(&retried),
        "{retried} is not in {reopened:?}"
    );
    assert_eq!(fake.prompts().len(), 2, "the retry is a new prompt");
}
