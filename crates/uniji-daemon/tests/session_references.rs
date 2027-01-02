//! `_sh.uniji/session/references` over a daemon's transcripts: what each marking rule puts in the
//! list, what an extension adds, and which locks a reading leaves free. The protocol's *Session
//! references* page states the rules.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::StopReason;
use futures::future::BoxFuture;
use serde_json::{Value, json};
use tokio::sync::Notify;
use uniji_daemon::extension::{DaemonExtension, Host, Reply};
use uniji_daemon::ipc::handle_request;
use uniji_daemon::session_file::{Transcript, record_entry};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    Gate, PromptLog, agent_text, end_session_turn, harness_rooted_at, prompt_stub_runner,
};
use uniji_protocol::entry::{EntryBody, EntryId, TranscriptEntry, v2};
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{
    Reference, ReferenceKind, SessionId, SessionReferencesRequest, SessionReferencesResponse,
};
use uniji_protocol::{RpcError, error_code};

use crate::calls::{new_session_in, turn_running, until};

const SOON: Duration = Duration::from_secs(20);

struct Daemon {
    state: Arc<SharedState>,
    _dir: tempfile::TempDir,
    root: PathBuf,
}

impl Daemon {
    fn new(gate: Option<Gate>) -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        let base = std::fs::canonicalize(dir.path()).expect("canonical");
        let root = base.join("root");
        std::fs::create_dir(&root).expect("root");
        let runner = prompt_stub_runner("stub", gate, PromptLog::new());
        let (state, _events) = harness_rooted_at(
            base.join("sessions"),
            vec![("stub".to_string(), runner)],
            std::slice::from_ref(&root),
        );
        Self {
            state,
            _dir: dir,
            root,
        }
    }

    async fn session(&self) -> SessionId {
        new_session_in(&self.state, &self.root).await
    }

    async fn transcript(&self, session: &str) -> Arc<Transcript> {
        Arc::clone(&self.state.sessions.lock().await[session].transcript)
    }

    async fn say(&self, session: &str, text: &str) -> EntryId {
        let transcript = self.transcript(session).await;
        record_entry(&self.state, session, &transcript, agent_text(text)).await
    }

    /// Says `text` and ends the turn, which is when a message is marked.
    async fn says(&self, session: &str, text: &str) -> EntryId {
        let id = self.say(session, text).await;
        end_session_turn(&self.state, session, Ok(StopReason::EndTurn)).await;
        id
    }

    async fn asked(
        &self,
        request: SessionReferencesRequest,
    ) -> Result<SessionReferencesResponse, RpcError> {
        ask(&self.state, request).await
    }

    async fn answer(&self, session: &str) -> SessionReferencesResponse {
        self.asked(SessionReferencesRequest::new(session))
            .await
            .expect("answers")
    }

    async fn references(&self, session: &str) -> Vec<Reference> {
        self.answer(session).await.references.expect("a list")
    }

    async fn check(&self, session: &str, revision: &str) -> Option<bool> {
        let request = SessionReferencesRequest {
            check: Some(revision.to_string()),
            ..SessionReferencesRequest::new(session)
        };
        self.asked(request).await.expect("answers").outdated
    }
}

async fn ask(
    state: &Arc<SharedState>,
    request: SessionReferencesRequest,
) -> Result<SessionReferencesResponse, RpcError> {
    let answer = handle_request(ClientRequest::References(request), state).await?;
    Ok(serde_json::from_value(answer).expect("decodes"))
}

/// Adds one `item` once let through, and says when it is asked.
#[derive(Default)]
struct Adding {
    asked: Notify,
    let_through: Notify,
}

impl DaemonExtension for Adding {
    fn owns(&self, _method: &str) -> bool {
        false
    }

    fn capability(&self) -> (&'static str, Value) {
        ("sh.uniji/adding", json!({}))
    }

    fn handle(
        &self,
        method: &str,
        _params: Value,
        _host: Host,
    ) -> BoxFuture<'_, Result<Reply, RpcError>> {
        Box::pin(std::future::ready(Err(RpcError::method_not_found(method))))
    }

    fn references<'a>(&'a self, _session_id: &'a SessionId) -> BoxFuture<'a, Vec<Reference>> {
        Box::pin(async {
            self.asked.notify_one();
            self.let_through.notified().await;
            let mut item = Reference::new(ReferenceKind::Other("item".into()), "shop #7");
            item.uri = Some("https://github.com/acme/shop/pull/7".into());
            vec![item]
        })
    }
}

#[tokio::test]
async fn each_kind_is_listed_by_its_own_marking_rules() {
    let daemon = Daemon::new(None);
    let session = daemon.session().await;
    let other = daemon.session().await;
    let file = daemon.root.join("lib.rs");
    std::fs::write(&file, "fn main() {}\n").expect("a file");
    daemon
        .state
        .sessions
        .lock()
        .await
        .get_mut(&other)
        .expect("held")
        .label = "Release".into();

    let path = file.display();
    let said = daemon
        .says(
            &session,
            &format!(
                "`{path}:1`, `{other}`, `https://a.example/code` and \
                 https://github.com/acme/app/pull/7\n\n\
                 ```\n{path} https://b.example/block\n```\n"
            ),
        )
        .await;

    let listed = daemon.references(&session).await;
    let kinds: Vec<_> = listed.iter().map(|entry| entry.kind.clone()).collect();
    assert_eq!(
        kinds,
        [
            ReferenceKind::ExternalLink,
            ReferenceKind::Session,
            ReferenceKind::File
        ]
    );
    let labels: Vec<_> = listed.iter().map(|entry| entry.label.as_str()).collect();
    assert_eq!(labels, ["app#7", "Release", "lib.rs"]);
    assert!(listed.iter().all(|entry| entry.entry_id == Some(said)));
    assert!(listed.iter().all(|entry| entry.at.is_some()));
    assert_eq!(listed[1].session_id.as_deref(), Some(other.as_str()));
    assert_eq!(listed[2].path.as_deref(), Some(file.as_path()));
    assert_eq!(listed[2].line, Some(1));
}

#[tokio::test]
async fn a_tool_calls_addresses_are_not_listed() {
    let daemon = Daemon::new(None);
    let session = daemon.session().await;
    let transcript = daemon.transcript(&session).await;
    let call = v2::ToolCallUpdate::new("t1").title("https://a.example".to_string());
    record_entry(&daemon.state, &session, &transcript, |_| {
        EntryBody::ToolCallUpdate(call)
    })
    .await;
    daemon.says(&session, "https://b.example").await;

    let listed = daemon.references(&session).await;
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].label, "b.example");
}

#[tokio::test]
async fn a_revision_holds_until_the_list_changes() {
    let daemon = Daemon::new(None);
    let session = daemon.session().await;
    let first = daemon.answer(&session).await;
    assert_eq!(first.references.as_deref(), Some(&[][..]));

    daemon.says(&session, "nothing to list").await;
    assert_eq!(daemon.check(&session, &first.revision).await, Some(false));
    daemon.says(&session, "https://a.example").await;
    assert_eq!(daemon.check(&session, &first.revision).await, Some(true));
}

#[tokio::test]
async fn an_address_being_written_is_listed_once_its_turn_ends() {
    let gate = Gate::closed();
    let daemon = Daemon::new(Some(gate.clone()));
    let session = daemon.session().await;
    let (state, id) = (Arc::clone(&daemon.state), session.clone());
    let prompted = tokio::spawn(async move { crate::calls::prompt(&state, &id, "go").await });
    turn_running(&daemon.state, &session).await;

    daemon.say(&session, "https://a.example/par").await;
    assert_eq!(daemon.references(&session).await, []);
    gate.open();
    prompted.await.expect("prompted");
    until("the address listed", async || {
        daemon.references(&session).await.len() == 1
    })
    .await;
}

#[tokio::test]
async fn an_unknown_session_is_refused() {
    let daemon = Daemon::new(None);
    let refused = daemon
        .asked(SessionReferencesRequest::new("nobody"))
        .await
        .expect_err("refused");
    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}

#[tokio::test]
async fn a_long_transcript_is_read_whole() {
    let daemon = Daemon::new(None);
    let session = daemon.session().await;
    let transcript = daemon.transcript(&session).await;
    transcript.lock().await.extend((1..=5_000).map(|id| {
        let text = if id % 1_000 == 0 {
            format!("https://a.example/{id}")
        } else {
            "a word".to_string()
        };
        TranscriptEntry {
            id,
            turn: 0,
            recorded_at: id,
            updated_at: 0,
            body: agent_text(&text)(id),
        }
    }));
    let listed = daemon.references(&session).await;
    let named: Vec<_> = listed.iter().filter_map(|entry| entry.entry_id).collect();
    assert_eq!(named, [5_000, 4_000, 3_000, 2_000, 1_000]);
}

#[tokio::test]
async fn the_session_list_is_free_while_an_extension_answers_and_a_transcript_is_waited_for() {
    let daemon = Daemon::new(None);
    let adding = Arc::new(Adding::default());
    daemon.state.extensions.link(vec![adding.clone()]);
    let session = daemon.session().await;
    daemon
        .says(&session, "https://github.com/acme/shop/pull/7#issue")
        .await;
    let transcript = daemon.transcript(&session).await;
    let held = transcript.lock().await;

    let (state, id) = (Arc::clone(&daemon.state), session.clone());
    let asking = tokio::spawn(async move { ask(&state, SessionReferencesRequest::new(id)).await });
    let session_list_is_free = async || {
        tokio::time::timeout(SOON, daemon.state.sessions.lock())
            .await
            .expect("nobody holds the session list")
            .len()
    };
    adding.asked.notified().await;
    session_list_is_free().await;

    adding.let_through.notify_one();
    for _ in 0..50 {
        tokio::time::sleep(Duration::from_millis(1)).await;
        session_list_is_free().await;
    }
    assert!(!asking.is_finished(), "it waits for the transcript");

    drop(held);
    let answer = asking.await.expect("asked").expect("answers");
    let listed = answer.references.expect("a list");
    assert_eq!(listed.len(), 1, "the item stands for the link: {listed:?}");
    assert_eq!(listed[0].label, "shop #7");
    assert!(listed[0].entry_id.is_some());
}
