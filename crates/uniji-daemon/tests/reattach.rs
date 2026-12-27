//! A daemon restart across adapter hosts that outlive it: the new daemon
//! re-attaches and serves the idle sessions their adapters still hold.

use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use agent_client_protocol::v1::schema::{ContentChunk, SessionUpdate, UsageUpdate};
use uniji_daemon::adapter::AdapterRunner;
use uniji_daemon::finish_notice::FinishNotice;
use uniji_daemon::ipc::handle_request;
use uniji_daemon::reattach::{Reattached, resume_last_run};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    CancelLog, ForeignHost, Gate, HostedKit, HostedStub, PromptLog, Wake,
    harness_keeping_tokens_declaring, kit_hosted_stub_runner,
};
use uniji_protocol::daemon::ArchiveSelfRequest;
use uniji_protocol::daemon::{DaemonRequest, StartSelfRequest};
use uniji_protocol::entry::v2::ContentBlock;
use uniji_protocol::entry::{EntryBody, v2};
use uniji_protocol::prompt::STOP_ERROR;
use uniji_protocol::{
    initialize::AdvertisedAgent,
    permission::RespondPermissionRequest,
    prompt::{CancelSessionNotification, PromptRequest, PromptRequestExt},
    request::ClientRequest,
    session::{
        ArchiveSessionRequest, ListSessionsRequest, ListSessionsResponse, NewSessionRequest,
        NewSessionResponse, OpenSessionRequest, OpenSessionResponse, ResumeSessionRequest,
        SessionState,
    },
};

mod adapter_upgrade;
mod agent_reload;
mod background_work;
mod session_tokens;
mod start_hooks;
mod stuck_start;

const SOON: Duration = Duration::from_secs(5);

struct Restart {
    _dir: tempfile::TempDir,
    sessions_dir: PathBuf,
    hosts_dir: PathBuf,
    hosts: Arc<Mutex<Vec<HostedStub>>>,
    kit: HostedKit,
    /// The command the second daemon declares `stub` with, when not none.
    declared: Option<String>,
    /// The hooks the second daemon declares.
    hooks: Vec<uniji_config::Hook>,
}

impl Restart {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("tempdir");
        let sessions_dir = dir.path().join("sessions");
        std::fs::create_dir_all(&sessions_dir).expect("the sessions dir");
        Self {
            sessions_dir,
            hosts_dir: dir.path().join("hosts"),
            _dir: dir,
            hosts: Arc::default(),
            kit: HostedKit::default(),
            declared: None,
            hooks: Vec::new(),
        }
    }

    /// Its stub holds every turn open until the gate opens, logs its prompts and
    /// speaks or asks when told.
    fn gated() -> Self {
        Self {
            kit: HostedKit {
                gate: Some(Gate::closed()),
                wake: Some(Wake::default()),
                prompts: PromptLog::new(),
                replay_cap: None,
                prompt_error: None,
                command: Vec::new(),
                cancels: CancelLog::new(),
                never_initializes: None,
            },
            ..Self::new()
        }
    }

    /// As [`Self::gated`], its stub refusing every prompt with `message`.
    fn refusing(message: &'static str) -> Self {
        let mut restart = Self::gated();
        restart.kit.prompt_error = Some(message);
        restart
    }

    /// Gated, its hosts started with `old` while the second daemon declares
    /// `stub` as `new`.
    fn retargeted() -> Self {
        let mut restart = Self::gated();
        restart.kit.command = vec!["old".to_string()];
        restart.declared = Some("new".to_string());
        restart
    }

    fn wake(&self) -> &Wake {
        self.kit.wake.as_ref().expect("a gated restart")
    }

    fn open_gate(&self) {
        if let Some(gate) = &self.kit.gate {
            gate.open();
        }
    }

    /// Ends every host, as a reboot would, leaving their sockets behind.
    fn lose_hosts(&self) {
        self.hosts.lock().map(|mut hosts| hosts.clear()).ok();
    }

    fn adapters(&self) -> Vec<(String, AdapterRunner)> {
        vec![(
            "stub".to_string(),
            kit_hosted_stub_runner(self.hosts_dir.clone(), self.hosts.clone(), self.kit.clone()),
        )]
    }

    /// Runs the first daemon on a runtime of its own and shuts it down, which
    /// closes every connection it held, as its process exiting would. A shutdown
    /// writes every acknowledgement first.
    fn first_daemon<T, F>(&self, work: impl FnOnce(Arc<SharedState>) -> F) -> T
    where
        F: Future<Output = T>,
    {
        let runtime = runtime();
        let out = runtime.block_on(async {
            let specs = vec![AdvertisedAgent::new(
                "stub".to_string(),
                self.kit.command.join(" "),
            )];
            let (state, _events) =
                harness_keeping_tokens_declaring(self.sessions_dir.clone(), self.adapters(), specs);
            state.extensions.serve_at(self.socket());
            let out = work(state.clone()).await;
            self.ended_turns_are_acknowledged(&state).await;
            uniji_daemon::testing::leave_hosts(&state);
            out
        });
        runtime.shutdown_timeout(SOON);
        out
    }

    /// An ended turn is in the transcript before its host is told, so a daemon
    /// stopped between the two leaves the next one a turn to take back.
    async fn ended_turns_are_acknowledged(&self, state: &Arc<SharedState>) {
        until("the hosts forget every ended turn", async || {
            let mut reported = Vec::new();
            for socket in uniji_adapter_host::hosted::host_sockets(&self.hosts_dir)
                .expect("the hosts directory reads")
            {
                match uniji_adapter_host::hosted::status(&socket).await {
                    Ok(host) => reported.extend(host.turns),
                    Err(uniji_adapter_host::hosted::Unreachable::NoListener) => {}
                    Err(_) => return false,
                }
            }
            for session_id in holding(state, &reported).await {
                if turn_ended(state, &session_id).await {
                    return false;
                }
            }
            true
        })
        .await;
    }

    fn second_daemon<T, F>(&self, work: impl FnOnce(Arc<SharedState>, Reattached) -> F) -> T
    where
        F: Future<Output = T>,
    {
        let runtime = runtime();
        let out = runtime.block_on(async {
            let specs = vec![AdvertisedAgent::new(
                "stub".to_string(),
                self.declared.clone().unwrap_or_default(),
            )];
            let (state, unsettled) = start_hooks::boot(self, specs).await;
            state.extensions.serve_at(self.socket());
            let report = tokio::time::timeout(
                SOON * 2,
                resume_last_run(&state, &self.hosts_dir, unsettled),
            )
            .await
            .expect("the daemon gets past its adapter hosts");
            work(state, report).await
        });
        runtime.shutdown_timeout(SOON);
        out
    }

    fn socket(&self) -> PathBuf {
        self.sessions_dir.with_file_name("uniji.sock")
    }

    fn token_file(&self) -> PathBuf {
        self.sessions_dir.with_file_name("session-tokens.json")
    }

    fn tokens_kept(&self) -> serde_json::Map<String, serde_json::Value> {
        std::fs::read(self.token_file())
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok())
            .unwrap_or_default()
    }

    fn agents_started(&self) -> usize {
        self.hosts.lock().map_or(0, |hosts| {
            hosts.iter().map(HostedStub::agents_started).sum()
        })
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a runtime")
}

async fn new_session(state: &Arc<SharedState>) -> String {
    let created = handle_request(
        ClientRequest::NewSession(NewSessionRequest::default().with_adapter("stub".to_string())),
        state,
    )
    .await
    .expect("a created session");
    serde_json::from_value::<NewSessionResponse>(created)
        .expect("decodes")
        .session_id
        .to_string()
}

async fn turn_ends(state: &Arc<SharedState>, session_id: &str) -> usize {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::TurnEnd(_)))
        .count()
}

async fn turn_ended(state: &Arc<SharedState>, session_id: &str) -> bool {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    matches!(
        entries.last().map(|entry| &entry.body),
        Some(EntryBody::TurnEnd(_))
    )
}

/// Prompts `session_id` and waits for that turn to end and its session to read so.
async fn prompt(state: &Arc<SharedState>, session_id: &str) {
    let before = turn_ends(state, session_id).await;
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "hi".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
    tokio::time::timeout(SOON, async {
        while turn_ends(state, session_id).await == before
            || status(state, session_id).await == SessionState::Running
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the turn ends");
}

async fn status(state: &Arc<SharedState>, session_id: &str) -> SessionState {
    let listed = handle_request(
        ClientRequest::ListSessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        ),
        state,
    )
    .await
    .expect("a session list");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .map(|session| session.status().clone())
        .expect("the session is listed")
}

async fn holding(state: &Arc<SharedState>, acp_session_ids: &[String]) -> Vec<String> {
    state
        .sessions
        .lock()
        .await
        .iter()
        .filter(|(_, entry)| {
            entry.archived_at.is_none()
                && entry
                    .acp_session_id
                    .as_ref()
                    .is_some_and(|id| acp_session_ids.contains(id))
        })
        .map(|(session_id, _)| session_id.clone())
        .collect()
}

async fn generation(state: &Arc<SharedState>, session_id: &str) -> u64 {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.generation)
        .expect("the session is listed")
}

async fn agent_messages(state: &Arc<SharedState>, session_id: &str) -> usize {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries
        .iter()
        .filter(|entry| matches!(entry.body, EntryBody::AgentMessage(_)))
        .count()
}

fn host_socket(restart: &Restart) -> PathBuf {
    uniji_adapter_host::hosted::host_paths(&restart.hosts_dir, "stub", 1).socket
}

#[test]
fn a_persisted_update_is_acked_to_the_host() {
    let restart = Restart::new();
    let socket = host_socket(&restart);
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        tokio::time::timeout(SOON, async {
            while uniji_adapter_host::host_ack::read_ack(&socket) == 0 {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("an acknowledgement on disk");
    });
}

#[test]
fn a_fresh_host_starts_its_acknowledgements_over() {
    let restart = Restart::new();
    let socket = host_socket(&restart);
    std::fs::create_dir_all(&restart.hosts_dir).expect("the hosts dir");
    std::fs::write(uniji_adapter_host::host_ack::ack_path(&socket), "100").expect("a stale ack");
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        until("the new host's updates are acknowledged", async || {
            (1..100).contains(&uniji_adapter_host::host_ack::read_ack(&socket))
        })
        .await;
    });
}

#[test]
fn a_restart_replays_nothing_already_in_the_transcript() {
    let restart = Restart::new();
    let (id, messages) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        let messages = agent_messages(&state, &id).await;
        (id, messages)
    });

    restart.second_daemon(async |state, _| {
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(agent_messages(&state, &id).await, messages);
    });
}

#[test]
fn a_reattached_sessions_prompt_streams_its_output() {
    let restart = Restart::new();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });

    restart.second_daemon(async |state, _| {
        let before = agent_messages(&state, &id).await;
        prompt(&state, &id).await;
        assert_eq!(agent_messages(&state, &id).await, before + 1);
    });
}

async fn last_stop_reason(state: &Arc<SharedState>, session_id: &str) -> Option<String> {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries.iter().rev().find_map(|entry| match &entry.body {
        EntryBody::TurnEnd(end) => Some(end.stop_reason.clone()),
        _ => None,
    })
}

async fn prompt_unanswered(state: &Arc<SharedState>, session_id: &str) {
    handle_request(
        ClientRequest::Prompt(PromptRequest::text(
            session_id.to_string(),
            "hi".to_string(),
        )),
        state,
    )
    .await
    .expect("the prompt is accepted");
    tokio::time::timeout(SOON, async {
        while status(state, session_id).await != SessionState::Running {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the turn runs");
}

#[test]
fn a_turn_no_host_runs_ends_cancelled() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        id
    });

    restart.lose_hosts();

    restart.second_daemon(async |state, _| {
        assert_ne!(status(&state, &id).await, SessionState::Running);
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some(uniji_protocol::prompt::STOP_CANCELLED)
        );
    });
}

#[test]
fn a_turn_the_agent_started_on_its_own_outlives_the_restart() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().start(&acp).expect("the agent wakes");
        until("the agent's own turn opens", async || {
            status(&state, &id).await == SessionState::Running
        })
        .await;
        (id, acp)
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, vec![id.clone()]);
        assert_eq!(status(&state, &id).await, SessionState::Running);
        assert_eq!(turn_ends(&state, &id).await, 0, "not closed as cancelled");

        restart
            .wake()
            .say(&acp, said("after the restart|"))
            .expect("says");
        restart.wake().end(&acp).expect("the agent's turn ends");
        until("the agent's own turn ends", async || {
            turn_ends(&state, &id).await == 1
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some("end_turn")
        );
        assert!(
            entries_json(&state, &id)
                .await
                .contains("after the restart|")
        );
    });
}

#[test]
fn a_cancel_sent_before_the_restart_ends_the_agent_s_own_turn_cancelled() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().start(&acp).expect("the agent wakes");
        until("the agent's own turn opens", async || {
            status(&state, &id).await == SessionState::Running
        })
        .await;
        uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(id.clone()), &state)
            .await
            .expect("the cancel is accepted");
        tokio::time::timeout(SOON, restart.kit.cancels.cancelled(1))
            .await
            .expect("the cancel reaches the agent");
        (id, acp)
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, vec![id.clone()]);
        assert_eq!(status(&state, &id).await, SessionState::Running);

        restart.wake().end(&acp).expect("the agent's turn ends");
        until("the agent's own turn ends", async || {
            turn_ends(&state, &id).await == 1
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some(uniji_protocol::prompt::STOP_CANCELLED)
        );
    });
}

#[test]
fn a_cancelled_turn_that_ends_between_daemons_still_ends_cancelled_behind_the_next() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().start(&acp).expect("the agent wakes");
        until("the agent's own turn opens", async || {
            status(&state, &id).await == SessionState::Running
        })
        .await;
        uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(id.clone()), &state)
            .await
            .expect("the cancel is accepted");
        tokio::time::timeout(SOON, restart.kit.cancels.cancelled(1))
            .await
            .expect("the cancel reaches the agent");
        (id, acp)
    });
    restart.wake().end(&acp).expect("the cancelled turn ends");
    restart
        .wake()
        .start(&acp)
        .expect("the agent starts another turn");

    restart.second_daemon(async |state, _| {
        until("the cancelled turn ends", async || {
            turn_ends(&state, &id).await == 1
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some(uniji_protocol::prompt::STOP_CANCELLED)
        );
        until("the next turn runs", async || {
            status(&state, &id).await == SessionState::Running
        })
        .await;

        restart.wake().end(&acp).expect("the next turn ends");
        until("the next turn ends", async || {
            turn_ends(&state, &id).await == 2
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some("end_turn"),
            "the next turn was never cancelled"
        );
    });
}

async fn acp_session_id(state: &Arc<SharedState>, session_id: &str) -> String {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.acp_session_id.clone())
        .expect("bound to an ACP session")
}

async fn entries_json(state: &Arc<SharedState>, session_id: &str) -> String {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await.clone();
    serde_json::to_string(&entries).expect("serializes")
}

async fn until<F: AsyncFnMut() -> bool>(what: &str, mut done: F) {
    tokio::time::timeout(SOON, async {
        while !done().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{what}"));
}

fn said(text: &str) -> SessionUpdate {
    SessionUpdate::AgentMessageChunk(ContentChunk::new(text.to_string().into()))
}

#[test]
fn a_turn_in_flight_finishes_after_the_restart() {
    let restart = Restart::gated();
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        let acp = acp_session_id(&state, &id).await;
        restart
            .wake()
            .say(&acp, said("before the restart|"))
            .expect("says");
        until("the update is in the transcript", async || {
            entries_json(&state, &id)
                .await
                .contains("before the restart|")
        })
        .await;
        (id, acp)
    });
    restart
        .wake()
        .say(&acp, said("while no daemon listens|"))
        .expect("says");

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, vec![id.clone()]);
        assert_eq!(status(&state, &id).await, SessionState::Running);
        restart.open_gate();
        until("the turn ends", async || {
            last_stop_reason(&state, &id).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some("end_turn")
        );
        assert_eq!(turn_ends(&state, &id).await, 1);
        let entries = entries_json(&state, &id).await;
        for said in [
            "before the restart|",
            "while no daemon listens|",
            "the stub",
        ] {
            assert_eq!(entries.matches(said).count(), 1, "{said} once in {entries}");
        }
        assert_ne!(status(&state, &id).await, SessionState::Running);
    });
}

fn set_read_only(path: &std::path::Path, read_only: bool) {
    let mut permissions = std::fs::metadata(path)
        .expect("the session file")
        .permissions();
    permissions.set_readonly(read_only);
    std::fs::set_permissions(path, permissions).expect("permissions change");
}

#[test]
fn an_update_whose_write_failed_is_replayed_to_the_next_daemon() {
    let restart = Restart::gated();
    let socket = host_socket(&restart);
    let (id, file) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().say(&acp, said("kept|")).expect("says");
        until("the kept update is acknowledged", async || {
            entries_json(&state, &id).await.contains("kept|")
                && uniji_adapter_host::host_ack::read_ack(&socket) > 0
        })
        .await;
        let acked = uniji_adapter_host::host_ack::read_ack(&socket);
        let file = restart
            .sessions_dir
            .join(uniji_daemon::session_file::transcript_file_name(&id));
        set_read_only(&file, true);
        restart.wake().say(&acp, said("lost|")).expect("says");
        until("the lost update is folded", async || {
            entries_json(&state, &id).await.contains("lost|")
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            uniji_adapter_host::host_ack::read_ack(&socket),
            acked,
            "an update not written is not acknowledged"
        );
        (id, file)
    });
    set_read_only(&file, false);

    restart.second_daemon(async |state, _| {
        until("the replay folds the lost update", async || {
            entries_json(&state, &id).await.contains("lost|")
        })
        .await;
        let entries = entries_json(&state, &id).await;
        for said in ["kept|", "lost|"] {
            assert_eq!(entries.matches(said).count(), 1, "{said} once in {entries}");
        }
    });
}

#[test]
fn a_turn_that_ended_while_no_daemon_listened_ends_from_the_replay() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        id
    });
    restart.open_gate();
    std::thread::sleep(Duration::from_millis(200));

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, vec![id.clone()]);
        until("the replayed turn end closes the turn", async || {
            last_stop_reason(&state, &id).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some("end_turn")
        );
        assert_eq!(turn_ends(&state, &id).await, 1);
        assert_eq!(
            entries_json(&state, &id).await.matches("the stub").count(),
            1
        );
    });
}

#[test]
fn a_turn_whose_reply_the_daemon_died_holding_ends_with_the_agents_stop_reason() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        state.fixtures.turn_end.arm();
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        restart.open_gate();
        until("the daemon holds the reply", async || {
            state.fixtures.turn_end.reached()
        })
        .await;
        assert_eq!(last_stop_reason(&state, &id).await, None);
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, vec![id.clone()]);
        until("the kept reply closes the turn", async || {
            last_stop_reason(&state, &id).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some("end_turn")
        );
        assert_eq!(turn_ends(&state, &id).await, 1);
    });
}

#[test]
fn a_turn_end_the_daemon_persisted_is_not_handed_over_again() {
    let restart = Restart::new();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, Vec::<String>::new());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(turn_ends(&state, &id).await, 1);
        assert_eq!(status(&state, &id).await, SessionState::Idle);
    });
}

const REFUSAL: &str = "the provider refused the turn";

#[test]
fn a_turn_whose_error_the_daemon_died_holding_fails_with_the_agents_error() {
    let restart = Restart::refusing(REFUSAL);
    let id = restart.first_daemon(async |state| {
        state.fixtures.turn_end.arm();
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        restart.open_gate();
        until("the daemon holds the error", async || {
            state.fixtures.turn_end.reached()
        })
        .await;
        assert_eq!(last_stop_reason(&state, &id).await, None);
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, vec![id.clone()]);
        until("the kept error closes the turn", async || {
            last_stop_reason(&state, &id).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some(STOP_ERROR)
        );
        assert_eq!(turn_ends(&state, &id).await, 1);
        let entries = entries_json(&state, &id).await;
        assert!(entries.contains(REFUSAL), "{entries}");
        assert!(!entries.contains("hostSeq"), "{entries}");
    });
}

#[test]
fn a_turn_error_the_daemon_persisted_is_not_handed_over_again() {
    let restart = Restart::refusing(REFUSAL);
    restart.open_gate();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        let entries = entries_json(&state, &id).await;
        assert!(entries.contains(REFUSAL), "{entries}");
        assert!(!entries.contains("hostSeq"), "{entries}");
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, Vec::<String>::new());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(turn_ends(&state, &id).await, 1);
    });
}

fn clean_end() -> EntryBody {
    EntryBody::TurnEnd(uniji_protocol::entry::TurnEndBody {
        stop_reason: "end_turn".to_string(),
    })
}

/// Appends `bodies` to the transcript on disk, in the turn after the last entry's
/// when `next_turn`, else in the same one.
fn append_on_disk(restart: &Restart, session_id: &str, next_turn: bool, bodies: Vec<EntryBody>) {
    let runtime = runtime();
    runtime.block_on(async {
        let (restored, _) = uniji_daemon::restore::restore_unsettled(&restart.sessions_dir).await;
        let transcript = restored
            .sessions
            .get(session_id)
            .map(|entry| entry.transcript.clone())
            .expect("restored");
        let last = transcript.lock().await.last().cloned().expect("an entry");
        let turn = last.turn + u64::from(next_turn);
        let path = restart
            .sessions_dir
            .join(uniji_daemon::session_file::transcript_file_name(session_id));
        let mut file = std::fs::OpenOptions::new()
            .append(true)
            .open(path)
            .expect("the transcript");
        for (id, body) in (last.id + 1..).zip(bodies) {
            let record = uniji_daemon::session_file::Record::entry(
                &uniji_protocol::entry::TranscriptEntry {
                    id,
                    turn,
                    recorded_at: last.recorded_at,
                    updated_at: 0,
                    body,
                },
            )
            .expect("stores");
            let line = serde_json::to_string(&record).expect("serializes");
            std::io::Write::write_all(&mut file, format!("{line}\n").as_bytes()).expect("appends");
        }
    });
}

/// The transcript holds the turn's end, as when the daemon persisted it and
/// wrote its acknowledgement but the host never heard it.
fn end_the_turn_on_disk(restart: &Restart, session_id: &str) {
    append_on_disk(restart, session_id, false, vec![clean_end()]);
}

/// A cleanly ended turn left a call running, as a background shell does, with
/// the task behind it kept.
fn leave_work_running_on_disk(restart: &Restart, session_id: &str) {
    leave_work_on_disk(
        restart,
        session_id,
        v2::ToolCallStatus::InProgress,
        uniji_daemon::air_tasks::TaskState::Running,
    );
}

/// A cleanly ended turn left a call paused, as a suspended `Monitor` does,
/// with the task behind it kept.
fn leave_work_paused_on_disk(restart: &Restart, session_id: &str) {
    leave_work_on_disk(
        restart,
        session_id,
        v2::ToolCallStatus::Paused,
        uniji_daemon::air_tasks::TaskState::Paused,
    );
}

fn leave_work_on_disk(
    restart: &Restart,
    session_id: &str,
    status: v2::ToolCallStatus,
    task_state: uniji_daemon::air_tasks::TaskState,
) {
    let call = v2::ToolCallUpdate::new("call-bg").status(status);
    append_on_disk(
        restart,
        session_id,
        true,
        vec![EntryBody::ToolCallUpdate(call), clean_end()],
    );
    keep_task_in_state_on_disk(restart, session_id, "call-bg", task_state);
}

/// Records one running task kept for `tool_call_id`, as the daemon does when
/// an agent starts one.
fn keep_task_on_disk(restart: &Restart, session_id: &str, tool_call_id: &str) {
    keep_task_in_state_on_disk(
        restart,
        session_id,
        tool_call_id,
        uniji_daemon::air_tasks::TaskState::Running,
    );
}

fn keep_task_in_state_on_disk(
    restart: &Restart,
    session_id: &str,
    tool_call_id: &str,
    state: uniji_daemon::air_tasks::TaskState,
) {
    let path = restart
        .sessions_dir
        .join(uniji_daemon::session_file::transcript_file_name(session_id));
    let mut file = std::fs::OpenOptions::new()
        .append(true)
        .open(path)
        .expect("the transcript");
    let task = uniji_daemon::air_tasks::KeptTask {
        id: format!("task-of-{tool_call_id}"),
        state,
        tool_call_id: Some(tool_call_id.to_string()),
        can_stop: true,
        output_file: None,
        stop_asked: false,
        subagent: None,
    };
    let line = serde_json::to_string(&uniji_daemon::session_file::Record::Background {
        tasks: vec![task],
    })
    .expect("serializes");
    std::io::Write::write_all(&mut file, format!("{line}\n").as_bytes()).expect("appends");
}

async fn background_call_status(
    state: &Arc<SharedState>,
    session_id: &str,
) -> Option<v2::ToolCallStatus> {
    let transcript = state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| entry.transcript.clone())
        .expect("the session is listed");
    let entries = transcript.lock().await;
    entries.iter().find_map(|entry| match &entry.body {
        EntryBody::ToolCallUpdate(call) if call.tool_call_id.0.as_ref() == "call-bg" => {
            call.status.value().cloned()
        }
        _ => None,
    })
}

#[test]
fn background_work_a_kept_host_still_runs_is_not_cut_off() {
    let restart = Restart::new();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    leave_work_running_on_disk(&restart, &id);

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        assert_eq!(turn_ends(&state, &id).await, 2, "no cut-off end");
        assert_eq!(
            background_call_status(&state, &id).await,
            Some(v2::ToolCallStatus::InProgress)
        );
    });
}

#[test]
fn paused_background_work_its_lost_host_ran_is_cut_off() {
    let restart = Restart::new();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    leave_work_paused_on_disk(&restart, &id);
    restart.lose_hosts();

    restart.second_daemon(async |state, _| {
        assert_eq!(turn_ends(&state, &id).await, 3, "a cut-off end of its own");
        assert_eq!(
            background_call_status(&state, &id).await,
            Some(v2::ToolCallStatus::Cancelled)
        );
    });
}

#[test]
fn background_work_its_lost_host_ran_is_cut_off() {
    let restart = Restart::new();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    leave_work_running_on_disk(&restart, &id);
    restart.lose_hosts();

    restart.second_daemon(async |state, _| {
        assert_eq!(turn_ends(&state, &id).await, 3, "a cut-off end of its own");
        assert_eq!(
            background_call_status(&state, &id).await,
            Some(v2::ToolCallStatus::Cancelled)
        );
    });
}

#[test]
fn a_turn_the_transcript_already_ended_is_not_taken_back() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        id
    });
    end_the_turn_on_disk(&restart, &id);

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, Vec::<String>::new());
        assert_eq!(status(&state, &id).await, SessionState::Idle);
    });
}

#[test]
fn a_turn_the_transcript_ended_with_work_running_is_not_taken_back() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        id
    });
    leave_work_running_on_disk(&restart, &id);

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, Vec::<String>::new());
        assert_eq!(status(&state, &id).await, SessionState::Idle);
        assert_eq!(
            background_call_status(&state, &id).await,
            Some(v2::ToolCallStatus::InProgress)
        );
    });
}

#[test]
fn background_work_a_retiring_host_runs_is_kept_with_it() {
    let restart = Restart::retargeted();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        id
    });
    leave_work_running_on_disk(&restart, &id);

    restart.second_daemon(async |state, report| {
        assert_eq!(report.handed, Vec::<String>::new());
        assert_eq!(report.retiring, vec![("stub".to_string(), 1)]);
        assert_eq!(report.bound, vec![id.clone()]);
        assert_ne!(status(&state, &id).await, SessionState::Running);
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(
            background_call_status(&state, &id).await,
            Some(v2::ToolCallStatus::InProgress),
            "a retiring host keeps the work it runs"
        );
        assert_eq!(generation(&state, &id).await, 1);
        restart.open_gate();
    });
}

#[test]
fn a_pending_permission_is_offered_again_and_its_answer_reaches_the_agent() {
    let restart = Restart::gated();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        let acp = acp_session_id(&state, &id).await;
        restart.wake().ask_permission(&acp).expect("asks");
        until("the session waits on a person", async || {
            status(&state, &id).await == SessionState::RequiresAction
        })
        .await;
        id
    });

    restart.second_daemon(async |state, _| {
        let permission_id = {
            let mut asked = None;
            until("the permission is offered again", async || {
                asked = state.asks.permissions.pending_for(&id).pop();
                asked.is_some()
            })
            .await;
            asked.expect("offered").permission_id
        };
        assert_eq!(status(&state, &id).await, SessionState::RequiresAction);
        assert_eq!(
            entries_json(&state, &id)
                .await
                .matches("_sh.uniji/permission\"")
                .count(),
            1
        );
        handle_request(
            ClientRequest::RespondPermission(RespondPermissionRequest {
                permission_id,
                outcome: v2::RequestPermissionOutcome::Selected(
                    v2::SelectedPermissionOutcome::new("allow"),
                ),
            }),
            &state,
        )
        .await
        .expect("the answer is taken");
        until("the agent has the answer", async || {
            restart.wake().permission_answers() == vec!["allow".to_string()]
        })
        .await;
    });
}

#[test]
fn an_overflowed_host_fails_its_sessions() {
    let mut restart = Restart::gated();
    restart.kit.gate = None;
    restart.kit.replay_cap = Some(4096);
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        (id.clone(), acp_session_id(&state, &id).await)
    });
    for _ in 0..64 {
        restart
            .wake()
            .say(&acp, said(&"x".repeat(200)))
            .expect("says");
    }
    std::thread::sleep(Duration::from_millis(200));

    restart.second_daemon(async |state, report| {
        assert_eq!(report.stopped.len(), 1, "{report:?}");
        until("the session is failed, not left reading idle", async || {
            state
                .sessions
                .lock()
                .await
                .get(&id)
                .is_some_and(|entry| entry.errored)
        })
        .await;
    });
}

fn sorted(mut ids: Vec<String>) -> Vec<String> {
    ids.sort();
    ids
}

#[test]
fn a_restart_with_idle_sessions_keeps_their_adapter() {
    let restart = Restart::new();
    let sessions = restart.first_daemon(async |state| {
        let mut ids = Vec::new();
        for _ in 0..2 {
            let id = new_session(&state).await;
            prompt(&state, &id).await;
            ids.push(id);
        }
        ids
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.adopted, vec![("stub".to_string(), 1)]);
        assert_eq!(report.bound, sorted(sessions.clone()));
        for id in &sessions {
            assert_eq!(status(&state, id).await, SessionState::Idle);
            prompt(&state, id).await;
        }
    });
    assert_eq!(restart.agents_started(), 1);
}

#[test]
fn a_reattached_session_keeps_its_generation() {
    let restart = Restart::new();
    let session = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });

    restart.second_daemon(async |state, _report| {
        assert_eq!(generation(&state, &session).await, 1);
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:1:"), "{fresh}");
    });
}

#[test]
fn a_host_gone_at_start_leaves_its_sessions_asleep() {
    let restart = Restart::new();
    let session = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    let socket = {
        let mut hosts = restart.hosts.lock().expect("the hosts");
        let host = hosts.pop().expect("a host");
        host.socket().to_path_buf()
    };

    restart.second_daemon(async |state, report| {
        assert_eq!(report.removed, vec![socket.clone()]);
        assert_eq!(status(&state, &session).await, SessionState::Asleep);
        prompt(&state, &session).await;
        assert_eq!(generation(&state, &session).await, 2);
    });
}

#[test]
fn an_archived_session_stays_asleep() {
    let restart = Restart::new();
    let (kept, archived) = restart.first_daemon(async |state| {
        let kept = new_session(&state).await;
        prompt(&state, &kept).await;
        let archived = new_session(&state).await;
        prompt(&state, &archived).await;
        handle_request(
            ClientRequest::Archive(ArchiveSessionRequest::new(archived.clone())),
            &state,
        )
        .await
        .expect("the session is archived");
        (kept, archived)
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![kept.clone()]);
        assert_eq!(status(&state, &archived).await, SessionState::Asleep);
    });
}

#[test]
fn a_held_session_refuses_a_system_prompt_its_agent_cannot_take_anew() {
    let restart = Restart::new();
    let archived = restart.first_daemon(async |state| {
        let archived = new_session(&state).await;
        prompt(&state, &archived).await;
        handle_request(
            ClientRequest::Archive(ArchiveSessionRequest::new(archived.clone())),
            &state,
        )
        .await
        .expect("the session is archived");
        archived
    });

    restart.second_daemon(async |state, _report| {
        let params = serde_json::from_value::<ResumeSessionRequest>(serde_json::json!({
            "sessionId": archived,
            "systemPrompt": {"mode": "append", "content": [{"type": "text", "text": "be brief"}]},
        }))
        .expect("decodes");

        let refused = handle_request(ClientRequest::Resume(params), &state)
            .await
            .expect_err("refused");

        assert_eq!(refused.reason(), Some("systemPromptBound"), "{refused:?}");
        let still_archived = state
            .sessions
            .lock()
            .await
            .get(&archived)
            .is_some_and(|entry| entry.archived_at.is_some());
        assert!(still_archived, "the session stays archived");
    });
}

#[test]
fn shutdown_leaves_hosts_running() {
    let restart = Restart::new();
    let socket = host_socket(&restart);
    restart.first_daemon(async |state| {
        new_session(&state).await;
        uniji_daemon::ipc::handle_daemon_request(DaemonRequest::Shutdown, &state)
            .await
            .expect("the daemon agrees to stop");
        state.shutdown.trigger();
    });
    let status = runtime().block_on(uniji_adapter_host::hosted::status(&socket));
    assert!(status.is_ok(), "{status:?}");
}

/// A first daemon leaves a turn running on `stub` generation 1, then its host
/// is replaced by one on host wire version 2.
fn foreign_after_a_turn(restart: &Restart, asking: bool) -> (String, String, ForeignHost) {
    let (id, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        let acp = acp_session_id(&state, &id).await;
        (id, acp)
    });
    restart.lose_hosts();
    let asking = if asking {
        vec![acp.clone()]
    } else {
        Vec::new()
    };
    let host = ForeignHost::start(&restart.hosts_dir, "stub", 1, 2, vec![acp.clone()], asking);
    (id, acp, host)
}

#[test]
fn a_foreign_host_is_waited_out_then_stopped() {
    let restart = Restart::gated();
    let (id, acp, host) = foreign_after_a_turn(&restart, false);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.waiting, vec![host.socket().to_path_buf()]);
        assert_eq!(report.stopped, Vec::<PathBuf>::new());
        assert_eq!(status(&state, &id).await, SessionState::Running);
        assert_eq!(last_stop_reason(&state, &id).await, None);
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(host.socket().exists(), "stopped while its turn runs");
        assert_eq!(host.frames_beyond_the_handshake(), 0);

        host.end_turn(&acp);
        until("the host is stopped", async || !host.socket().exists()).await;
        until("the session settles", async || {
            status(&state, &id).await == SessionState::Asleep
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some(uniji_protocol::prompt::STOP_CANCELLED)
        );
    });
}

/// A first daemon leaves a child's turn running for the parent that asked to be told of its end,
/// then the child's host is replaced by one on host wire version 2.
fn foreign_under_a_child(restart: &Restart) -> (String, String, String, ForeignHost) {
    let (parent, child, acp) = restart.first_daemon(async |state| {
        let parent = new_session(&state).await;
        let tokens = state.extensions.session_tokens();
        let token = tokens.mint().expect("mints");
        tokens.bind(&token, parent.clone());
        let start = DaemonRequest::StartSelf(StartSelfRequest {
            token,
            prompt: Some("review it".to_string()),
            notify_on_finish: Some(true),
            ..StartSelfRequest::default()
        });
        let started = uniji_daemon::ipc::handle_daemon_request(start, &state)
            .await
            .expect("starts");
        let child = started["sessionId"].as_str().expect("an id").to_string();
        let acp = acp_session_id(&state, &child).await;
        (parent, child, acp)
    });
    restart.lose_hosts();
    let host = ForeignHost::start(&restart.hosts_dir, "stub", 1, 2, vec![acp.clone()], vec![]);
    (parent, child, acp, host)
}

async fn told_of(state: &Arc<SharedState>, parent: &str, child: &str) -> bool {
    let transcript = Arc::clone(&state.sessions.lock().await[parent].transcript);
    let entries = transcript.lock().await;
    entries.iter().any(|entry| {
        entry.body.is_prompt() && entry.body.text().is_some_and(|text| text.contains(child))
    })
}

#[test]
fn a_parent_is_told_once_its_childs_foreign_host_is_waited_out() {
    let restart = Restart::gated();
    let (parent, child, acp, host) = foreign_under_a_child(&restart);
    restart.second_daemon(async |state, _| {
        uniji_daemon::finish_notice::deliver_owed(&state).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !told_of(&state, &parent, &child).await,
            "told while the child's turn runs"
        );

        host.end_turn(&acp);

        until("the parent is told", async || {
            told_of(&state, &parent, &child).await
        })
        .await;
    });
}

#[test]
fn a_waited_out_host_leaves_the_notice_of_a_child_elsewhere_armed() {
    let restart = Restart::gated();
    let (drained_parent, drained_child, acp, host) = foreign_under_a_child(&restart);
    restart.second_daemon(async |state, _| {
        let parent = new_session(&state).await;
        let child = new_session(&state).await;
        let armed = FinishNotice {
            title: None,
            hops: 1,
            how: None,
            sending: false,
        };
        {
            let mut sessions = state.sessions.lock().await;
            let entry = sessions.get_mut(&child).expect("listed");
            entry.parent = Some(parent.clone());
            entry.finish_notice = Some(armed.clone());
        }

        host.end_turn(&acp);
        until("the drained host's child is reported", async || {
            told_of(&state, &drained_parent, &drained_child).await
        })
        .await;
        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(!told_of(&state, &parent, &child).await);
        let kept = state.sessions.lock().await[&child].finish_notice.clone();
        assert_eq!(kept, Some(armed));
    });
}

#[test]
fn a_prompt_to_a_waited_out_session_is_refused() {
    let restart = Restart::gated();
    let (id, _, host) = foreign_after_a_turn(&restart, false);
    let started = restart.agents_started();
    restart.second_daemon(async |state, _| {
        let refused = handle_request(
            ClientRequest::Prompt(PromptRequest::text(id.clone(), "more".to_string())),
            &state,
        )
        .await
        .expect_err("refused while its host finishes");
        assert!(refused.message.contains("still finishing"), "{refused:?}");
        assert_eq!(host.frames_beyond_the_handshake(), 0);
    });
    assert_eq!(restart.agents_started(), started);
}

#[test]
fn a_foreign_host_asking_a_person_is_stopped_at_once() {
    let restart = Restart::gated();
    let (id, _, host) = foreign_after_a_turn(&restart, true);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.stopped, vec![host.socket().to_path_buf()]);
        assert_eq!(report.waiting, Vec::<PathBuf>::new());
        assert_ne!(status(&state, &id).await, SessionState::Running);
    });
}

#[test]
fn a_changed_command_lets_the_running_turn_finish() {
    let restart = Restart::retargeted();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        id
    });
    let socket = host_socket(&restart);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.retiring, vec![("stub".to_string(), 1)]);
        assert_eq!(report.stopped, Vec::<PathBuf>::new());
        assert_eq!(status(&state, &id).await, SessionState::Running);

        restart.open_gate();
        until("the turn ends", async || {
            last_stop_reason(&state, &id).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &id).await.as_deref(),
            Some("end_turn")
        );
        assert!(agent_messages(&state, &id).await > 0);
        until("the host is retired", async || !socket.exists()).await;
        assert_eq!(status(&state, &id).await, SessionState::Asleep);
    });
}

#[test]
fn a_retiring_hosts_idle_session_binds_to_a_fresh_generation() {
    let restart = Restart::retargeted();
    let (idle, busy) = restart.first_daemon(async |state| {
        let idle = new_session(&state).await;
        let busy = new_session(&state).await;
        prompt_unanswered(&state, &busy).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        (idle, busy)
    });
    restart.second_daemon(async |state, _| {
        assert_eq!(status(&state, &idle).await, SessionState::Asleep);
        assert_eq!(status(&state, &busy).await, SessionState::Running);
        let started = restart.agents_started();
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(idle.clone(), "hi".to_string())),
            &state,
        )
        .await
        .expect("the prompt is accepted");
        assert!(generation(&state, &idle).await >= 2);
        assert_eq!(restart.agents_started(), started + 1);
        restart.open_gate();
    });
}

#[test]
fn a_new_session_during_retirement_gets_a_fresh_generation() {
    let restart = Restart::retargeted();
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
    });
    restart.second_daemon(async |state, _| {
        let id = new_session(&state).await;
        assert!(id.starts_with("stub:2:"), "{id}");
        restart.open_gate();
    });
}

#[test]
fn a_foreign_turn_that_ended_unacknowledged_is_not_waited_on() {
    let restart = Restart::gated();
    let (id, acp, host) = foreign_after_a_turn(&restart, false);
    host.end_turn(&acp);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.waiting, vec![host.socket().to_path_buf()]);
        until("the host is stopped", async || !host.socket().exists()).await;
        until("the session settles", async || {
            status(&state, &id).await == SessionState::Asleep
        })
        .await;
    });
}

#[test]
fn a_foreign_host_that_asks_a_person_while_draining_is_stopped() {
    let restart = Restart::gated();
    let (id, acp, host) = foreign_after_a_turn(&restart, false);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.waiting, vec![host.socket().to_path_buf()]);
        tokio::time::sleep(Duration::from_millis(300)).await;
        host.ask(&acp);
        until("the host is stopped", async || !host.socket().exists()).await;
        until("the session settles", async || {
            status(&state, &id).await != SessionState::Running
        })
        .await;
    });
}

#[test]
fn a_retiring_connection_stays_reachable_by_its_generation() {
    let restart = Restart::retargeted();
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
    });
    restart.second_daemon(async |state, _| {
        new_session(&state).await;
        let fresh = uniji_daemon::adapter::sender_for(&state, "stub", 2)
            .await
            .expect("the fresh connection");
        let retiring = uniji_daemon::adapter::sender_for(&state, "stub", 1)
            .await
            .expect("the retiring connection");
        assert!(!retiring.same_channel(&fresh));
        restart.open_gate();
        until("the retired connection is let go", async || {
            uniji_daemon::adapter::sender_for(&state, "stub", 1)
                .await
                .is_none()
        })
        .await;
    });
}

#[test]
fn a_waited_out_hosts_generation_is_not_reused() {
    let restart = Restart::gated();
    let (_, acp) = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        let acp = acp_session_id(&state, &id).await;
        (id, acp)
    });
    restart.lose_hosts();
    let host = ForeignHost::start(&restart.hosts_dir, "stub", 7, 2, vec![acp], Vec::new());
    restart.second_daemon(async |state, report| {
        assert_eq!(report.waiting, vec![host.socket().to_path_buf()]);
        let fresh = new_session(&state).await;
        assert!(generation(&state, &fresh).await > 7, "{fresh}");
        assert!(host.socket().exists());
    });
}

async fn binding_is_released(state: &Arc<SharedState>, session_id: &str) -> bool {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .is_some_and(|entry| {
            entry.prompt_tx.is_none()
                && entry.turn.is_none()
                && entry.config_handle.is_none()
                && entry.steer_handle.is_none()
                && entry.prompt_capabilities.is_none()
        })
}

#[test]
fn a_retired_session_lets_go_of_everything_its_binding_held() {
    let restart = Restart::retargeted();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        id
    });
    restart.second_daemon(async |state, _| {
        restart.open_gate();
        until("the session is retired", async || {
            status(&state, &id).await == SessionState::Asleep
        })
        .await;
        assert!(binding_is_released(&state, &id).await);
    });
}

#[test]
fn a_session_whose_turn_ended_leaves_a_retiring_host_while_another_runs() {
    let restart = Restart::retargeted();
    let (done, running) = restart.first_daemon(async |state| {
        let done = new_session(&state).await;
        let running = new_session(&state).await;
        prompt_unanswered(&state, &done).await;
        prompt_unanswered(&state, &running).await;
        until("the stub has both prompts", async || {
            restart.kit.prompts.prompts().len() == 2
        })
        .await;
        (done, running)
    });
    restart.second_daemon(async |state, _| {
        uniji_daemon::ipc::cancel_session(CancelSessionNotification::new(done.clone()), &state)
            .await
            .expect("the cancel is accepted");
        until(
            "the cancelled session leaves the retiring host",
            async || status(&state, &done).await == SessionState::Asleep,
        )
        .await;
        assert_eq!(status(&state, &running).await, SessionState::Running);
        handle_request(
            ClientRequest::Prompt(PromptRequest::text(done.clone(), "again".to_string())),
            &state,
        )
        .await
        .expect("the prompt is accepted");
        assert!(generation(&state, &done).await >= 2);
        restart.open_gate();
    });
}

async fn usage_used(state: &Arc<SharedState>, session_id: &str) -> Option<u64> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .and_then(|entry| entry.usage.as_ref().map(|usage| usage.used))
}

async fn command_names(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    state
        .sessions
        .lock()
        .await
        .get(session_id)
        .map(|entry| {
            entry
                .available_commands
                .iter()
                .map(|command| command.name().to_string())
                .collect()
        })
        .unwrap_or_default()
}

#[test]
fn an_idle_sessions_usage_and_commands_outlive_the_restart() {
    let restart = Restart::gated();
    let socket = host_socket(&restart);
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        restart
            .wake()
            .commands(&acp, &["review"])
            .expect("announces");
        until("the commands land", async || {
            command_names(&state, &id).await == ["review"]
        })
        .await;
        prompt_unanswered(&state, &id).await;
        restart
            .wake()
            .say(
                &acp,
                SessionUpdate::UsageUpdate(UsageUpdate::new(42_000, 200_000)),
            )
            .expect("reads");
        until("the reading lands", async || {
            usage_used(&state, &id).await == Some(42_000)
        })
        .await;
        let read = uniji_adapter_host::host_ack::read_ack(&socket);
        restart.open_gate();
        until("the turn ends", async || turn_ends(&state, &id).await == 1).await;
        until("the host is acknowledged past the reading", async || {
            uniji_adapter_host::host_ack::read_ack(&socket) > read
        })
        .await;
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        until(
            "the adopted session reads its usage and commands",
            async || {
                usage_used(&state, &id).await == Some(42_000)
                    && command_names(&state, &id).await == ["review"]
            },
        )
        .await;
        assert_eq!(turn_ends(&state, &id).await, 1, "no new turn ran");
    });
}

async fn title(state: &Arc<SharedState>, session_id: &str) -> String {
    let listed = handle_request(
        ClientRequest::ListSessions(
            ListSessionsRequest::default()
                .archived(uniji_protocol::session::SessionArchiveFilter::Include),
        ),
        state,
    )
    .await
    .expect("a session list");
    serde_json::from_value::<ListSessionsResponse>(listed)
        .expect("decodes")
        .sessions
        .into_iter()
        .find(|session| session.id == session_id)
        .map(|session| session.title)
        .expect("the session is listed")
}

async fn suggestion_texts(state: &Arc<SharedState>, session_id: &str) -> Vec<String> {
    let opened = handle_request(
        ClientRequest::OpenSession(OpenSessionRequest {
            session_id: session_id.to_string(),
            limit: None,
        }),
        state,
    )
    .await
    .expect("the session is listed");
    serde_json::from_value::<OpenSessionResponse>(opened)
        .expect("decodes")
        .prompt_suggestions
        .into_iter()
        .flat_map(|suggestion| suggestion.prompt)
        .filter_map(|block| match block {
            ContentBlock::Text(text) => Some(text.text),
            _ => None,
        })
        .collect()
}

#[test]
fn an_idle_sessions_prompt_suggestions_outlive_the_restart() {
    let restart = Restart::gated();
    let socket = host_socket(&restart);
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let acp = acp_session_id(&state, &id).await;
        prompt_unanswered(&state, &id).await;
        until("the prompt reaches the agent", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;
        restart
            .wake()
            .raw(
                &acp,
                &serde_json::json!({"sessionUpdate": "session_info_update",
                    "title": "Predicted title",
                    "_meta": {"promptSuggestions": {"suggestions": [{"text": "Run the tests"}]}}}),
            )
            .expect("predicts");
        restart
            .wake()
            .raw(
                &acp,
                &serde_json::json!({"sessionUpdate": "session_info_update",
                    "title": "Latest title"}),
            )
            .expect("retitles");
        until("the title lands", async || {
            title(&state, &id).await == "Latest title"
        })
        .await;
        let read = uniji_adapter_host::host_ack::read_ack(&socket);
        restart.open_gate();
        until("the turn ends", async || turn_ends(&state, &id).await == 1).await;
        until("the prediction shows", async || {
            suggestion_texts(&state, &id).await == ["Run the tests"]
        })
        .await;
        until("the host is acknowledged past the prediction", async || {
            uniji_adapter_host::host_ack::read_ack(&socket) > read
        })
        .await;
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        until("the adopted session reads its prediction", async || {
            suggestion_texts(&state, &id).await == ["Run the tests"]
        })
        .await;
        assert_eq!(title(&state, &id).await, "Latest title", "no title resent");
        assert_eq!(turn_ends(&state, &id).await, 1, "no new turn ran");
    });
}
