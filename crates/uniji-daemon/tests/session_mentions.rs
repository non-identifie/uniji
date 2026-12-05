//! The sessions a settled turn's messages are marked as naming (the protocol's
//! session-links page).

use std::sync::Arc;
use std::time::Duration;

use agent_client_protocol::v1::schema::StopReason;
use uniji_daemon::file_links::link_turn;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::restore::restore;
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    PromptLog, agent_text, end_session_turn, harness_rooted_at, prompt_stub_runner,
};
use uniji_daemon::transcript::{Transcript, record_entry};
use uniji_daemon::turn_end::Ending;
use uniji_protocol::entry::{EntryBody, EntryId};
use uniji_protocol::file_link::message_links;
use uniji_protocol::request::ClientRequest;
use uniji_protocol::session::{ArchiveSessionRequest, NewSessionRequest, NewSessionResponse};
use uniji_protocol::session_mention::{SessionMention, message_mentions};

struct Daemon {
    state: Arc<SharedState>,
    dir: tempfile::TempDir,
}

impl Daemon {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("temp dir");
        std::fs::create_dir(dir.path().join("sessions")).expect("sessions");
        let root = std::fs::canonicalize(dir.path()).expect("canonical");
        let (state, _events) = harness_rooted_at(
            dir.path().join("sessions"),
            vec![(
                "stub".to_string(),
                prompt_stub_runner("stub", None, PromptLog::new()),
            )],
            &[root],
        );
        Self { state, dir }
    }

    async fn session(&self) -> (String, Arc<Transcript>) {
        let created = handle_request(
            ClientRequest::NewSession(NewSessionRequest {
                cwd: Some(std::fs::canonicalize(self.dir.path()).expect("canonical")),
                ..NewSessionRequest::default()
            }),
            &self.state,
        )
        .await
        .expect("the adapter starts");
        let id = serde_json::from_value::<NewSessionResponse>(created)
            .expect("decodes")
            .session_id
            .to_string();
        let transcript = self.transcript(&id).await;
        (id, transcript)
    }

    async fn transcript(&self, id: &str) -> Arc<Transcript> {
        let sessions = self.state.sessions.lock().await;
        Arc::clone(&sessions.get(id).expect("held").transcript)
    }

    async fn say(&self, (id, transcript): &(String, Arc<Transcript>), text: &str) -> EntryId {
        record_entry(&self.state, id, transcript, agent_text(text)).await
    }

    async fn settle(&self, (id, _): &(String, Arc<Transcript>)) {
        end_session_turn(&self.state, id, Ending::Stopped(StopReason::EndTurn)).await;
    }
}

async fn body(transcript: &Transcript, id: EntryId) -> EntryBody {
    let held = transcript.lock().await;
    let entry = held.iter().find(|entry| entry.id == id).expect("entry");
    entry.body.clone()
}

fn whole(text: &str, id: &str) -> Vec<SessionMention> {
    let start = text.find(id).expect("spelled");
    vec![SessionMention {
        start: u32::try_from(start).expect("fits"),
        end: u32::try_from(start + id.len()).expect("fits"),
        session_id: id.to_string(),
    }]
}

#[tokio::test]
async fn a_settled_turn_marks_its_mentions() {
    let daemon = Daemon::new();
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    let text = format!("waiting on {other}, not {}", one.0);
    let id = daemon.say(&one, &text).await;
    daemon.settle(&one).await;

    assert_eq!(
        message_mentions(&body(&one.1, id).await),
        whole(&text, &other)
    );
}

#[tokio::test]
async fn a_streaming_message_carries_none() {
    let daemon = Daemon::new();
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    let id = daemon.say(&one, &format!("waiting on {other}")).await;

    assert_eq!(message_mentions(&body(&one.1, id).await), []);
    daemon.settle(&one).await;
    assert_eq!(message_mentions(&body(&one.1, id).await).len(), 1);
}

#[tokio::test]
async fn an_archived_session_is_marked() {
    let daemon = Daemon::new();
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    handle_request(
        ClientRequest::Archive(ArchiveSessionRequest::new(other.clone())),
        &daemon.state,
    )
    .await
    .expect("archives");
    let text = format!("done in {other}");
    let id = daemon.say(&one, &text).await;
    daemon.settle(&one).await;

    assert_eq!(
        message_mentions(&body(&one.1, id).await),
        whole(&text, &other)
    );
}

#[tokio::test]
async fn file_links_and_mentions_share_a_message() {
    let daemon = Daemon::new();
    std::fs::write(daemon.dir.path().join("a.md"), "# A\n").expect("file");
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    let text = format!("`a.md` is {other}'s");
    let id = daemon.say(&one, &text).await;
    daemon.settle(&one).await;

    let held = body(&one.1, id).await;
    assert_eq!(message_links(&held).len(), 1);
    assert_eq!(message_mentions(&held), whole(&text, &other));
}

#[tokio::test]
async fn a_vault_link_holding_a_session_id_is_a_file_link_alone() {
    let daemon = Daemon::new();
    let dir = daemon.dir.path();
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    std::fs::create_dir(dir.join("notes")).expect("vault");
    std::fs::write(dir.join(format!("notes/{other}.md")), "# A\n").expect("note");
    let registry = dir.join("obsidian.json");
    let listed = serde_json::json!({ "vaults": { "v": { "path": dir.join("notes") } } });
    std::fs::write(&registry, listed.to_string()).expect("registry");
    daemon.state.vaults.read_registry_at(registry);
    let url = format!("obsidian://open?vault=notes&file={other}");
    let text = format!("[{other}]({url}) is {other}'s, and <{url}>");
    let id = daemon.say(&one, &text).await;
    daemon.settle(&one).await;

    let held = body(&one.1, id).await;
    let after = text.find(" is ").expect("spelled") + " is ".len();
    let mentions = message_mentions(&held);
    assert_eq!(message_links(&held).len(), 2);
    assert_eq!(mentions.len(), 1);
    assert_eq!(mentions[0].start as usize, after);
}

#[tokio::test]
async fn marks_survive_a_restore() {
    let daemon = Daemon::new();
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    let text = format!("waiting on {other}");
    let id = daemon.say(&one, &text).await;
    daemon.settle(&one).await;

    let restored = restore(&daemon.dir.path().join("sessions")).await;
    let held = restored.sessions.get(&one.0).expect("restored");
    assert_eq!(
        message_mentions(&body(&held.transcript, id).await),
        whole(&text, &other)
    );
}

#[tokio::test]
async fn a_missed_deadline_keeps_the_mentions() {
    let daemon = Daemon::new();
    std::fs::write(daemon.dir.path().join("a.md"), "# A\n").expect("file");
    let (one, (other, _)) = (daemon.session().await, daemon.session().await);
    let absent: Vec<String> = (0..2000).map(|n| format!("`{n}.md`")).collect();
    let text = format!("{} `a.md` is {other}'s", absent.join(" "));
    let id = daemon.say(&one, &text).await;
    link_turn(&daemon.state, &one.0, &one.1, Duration::ZERO).await;

    let held = body(&one.1, id).await;
    assert_eq!(message_links(&held), []);
    assert_eq!(message_mentions(&held), whole(&text, &other));
}
