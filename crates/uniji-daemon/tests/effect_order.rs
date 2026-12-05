//! A connection's requests take effect in the order they were sent, and each is answered when
//! it finishes: a slow request holds back only the requests on its own session.
//!
//! The protocol specification's *Transports* page, § Ordering.

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{ConfigOptionsStub, Gate, harness, session_options_stub_runner};
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::{
    initialize::{Implementation, InitializeRequest, InitializeRequestExt},
    method,
    prompt::{PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{NewSessionRequest, NewSessionResponse},
    session_options::{SessionConfigOptionValue, SetSessionConfigOptionRequest},
};

const SOON: Duration = Duration::from_secs(5);
const HELD: &str = "large";

/// A client connected the way one over a socket is.
struct Connected {
    lines: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
}

impl Connected {
    async fn to(state: &Arc<SharedState>) -> Self {
        let (client, server) = tokio::io::duplex(1 << 20);
        let (read, write) = tokio::io::split(server);
        tokio::spawn(uniji_daemon::ipc::serve_connection(
            ByteLines::new(read),
            ByteSink(write),
            state.clone(),
        ));
        let (read, write) = tokio::io::split(client);
        let mut connected = Self {
            lines: BufReader::new(read).lines(),
            write,
        };
        let initialize =
            InitializeRequest::uniji_client(Implementation::new("uniji-test", "0.0.0"));
        let initialize = serde_json::to_value(initialize).expect("serialises");
        connected.request(1, method::INITIALIZE, &initialize).await;
        connected.reply().await;
        connected
    }

    async fn request(&mut self, id: i64, method: &str, params: &Value) {
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        let line = format!("{frame}\n");
        self.write.write_all(line.as_bytes()).await.expect("writes");
    }

    async fn resumed(&mut self, id: i64, session_id: &str) {
        let resume = json!({"sessionId": session_id});
        self.request(id, method::RESUME, &resume).await;
        let reply = self.reply().await;
        assert!(reply.get("result").is_some(), "{reply}");
    }

    async fn set_model(&mut self, id: i64, session_id: &str, value: &str) {
        let set = SetSessionConfigOptionRequest::new(
            session_id.to_string(),
            "model",
            SessionConfigOptionValue::from(value),
        );
        let set = serde_json::to_value(set).expect("serialises");
        self.request(id, method::SET_CONFIG_OPTION, &set).await;
    }

    async fn prompt(&mut self, id: i64, session_id: &str) {
        let prompt = PromptRequest::text(session_id.to_string(), "go".to_string());
        let prompt = serde_json::to_value(prompt).expect("serialises");
        self.request(id, method::PROMPT, &prompt).await;
    }

    /// The next reply, skipping notifications.
    async fn reply(&mut self) -> Value {
        loop {
            let line = tokio::time::timeout(SOON, self.lines.next_line())
                .await
                .expect("the daemon replies")
                .expect("reads")
                .expect("the daemon did not close");
            let frame: Value = serde_json::from_str(&line).expect("json");
            if frame.get("id").is_some() {
                return frame;
            }
        }
    }
}

fn daemon(gate: &Gate) -> (Arc<SharedState>, ConfigOptionsStub) {
    let stub = ConfigOptionsStub::new().holding_sets_to(HELD, gate.clone());
    let (state, _events) = harness(vec![(
        "claude".to_string(),
        session_options_stub_runner("acp", stub.clone()),
    )]);
    (state, stub)
}

async fn new_session(state: &Arc<SharedState>) -> String {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("claude".to_string())),
        state,
    )
    .await
    .expect("the adapter starts");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

#[tokio::test]
async fn a_request_on_another_session_is_answered_before_a_slow_one_before_it() {
    let gate = Gate::closed();
    let (state, _stub) = daemon(&gate);
    let slow = new_session(&state).await;
    let fast = new_session(&state).await;
    let mut client = Connected::to(&state).await;
    client.resumed(10, &slow).await;
    client.resumed(11, &fast).await;

    client.set_model(2, &slow, HELD).await;
    client.set_model(3, &fast, "lite").await;

    let first = client.reply().await;
    assert_eq!(first["id"], 3, "{first}");
    assert!(first.get("result").is_some(), "{first}");
    gate.open();
    let second = client.reply().await;
    assert_eq!(second["id"], 2, "{second}");
    assert!(second.get("result").is_some(), "{second}");
}

#[tokio::test]
async fn a_config_set_takes_effect_before_the_prompt_sent_behind_it() {
    let gate = Gate::closed();
    let (state, stub) = daemon(&gate);
    let session = new_session(&state).await;
    let mut client = Connected::to(&state).await;
    client.resumed(10, &session).await;

    client.set_model(2, &session, HELD).await;
    client.prompt(3, &session).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        stub.turns().is_empty(),
        "the prompt waits on the set before it"
    );

    gate.open();
    let set = client.reply().await;
    assert_eq!(set["id"], 2, "{set}");
    let deadline = tokio::time::Instant::now() + SOON;
    while stub.turns().is_empty() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the prompt reaches the agent"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let turns = stub.turns();
    let [(_, options)] = turns.as_slice() else {
        panic!("one turn: {turns:?}");
    };
    let options = serde_json::to_value(options).expect("serialises");
    let model = options
        .as_array()
        .and_then(|options| options.iter().find(|option| option["id"] == "model"))
        .expect("a model option");
    assert_eq!(model["currentValue"], HELD, "{model}");
}
