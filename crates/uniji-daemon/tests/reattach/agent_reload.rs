//! A daemon asked to reread its agents takes them as declared now: new work on an agent
//! whose command changed goes to a host started with the new command, an added agent takes
//! sessions, a removed one takes none, and a connected client is told.

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, DuplexStream, ReadHalf, WriteHalf};
use uniji_config::DeclaredAdapter;
use uniji_daemon::ipc::handle_daemon_request;
use uniji_daemon::transport::{ByteLines, ByteSink};
use uniji_protocol::daemon::ReloadAgentsResponse;
use uniji_protocol::initialize::{Implementation, InitializeRequest, InitializeRequestExt};
use uniji_protocol::{method, notification};

use super::*;

const OLD: &str = "old-agent --acp";
const NEW: &str = "new-agent --acp";
const OTHER: &str = "other-agent --acp";

/// What the configuration file reads as: each agent and its command, or why it does not read.
type File = Arc<Mutex<Result<Vec<(String, String)>, String>>>;

/// A gated restart whose stub is declared as [`OLD`] and reread from `File`.
fn rereadable() -> (Restart, File) {
    let mut restart = Restart::gated();
    restart.kit.command = shell_words::split(OLD).expect("a command");
    let file = Arc::new(Mutex::new(Ok(vec![("stub".to_string(), OLD.to_string())])));
    (restart, file)
}

fn read_from(state: &Arc<SharedState>, file: &File) {
    let file = file.clone();
    state.agent_source.set(Arc::new(move || {
        let read = file.lock().expect("the file").clone();
        read.map(|agents| {
            agents
                .into_iter()
                .map(|(name, command)| DeclaredAdapter::new(name, command))
                .collect()
        })
        .map_err(|error| anyhow::anyhow!(error))
    }));
}

/// [`read_from`], an agent the file adds starting on the restart's stub.
fn adding_from(state: &Arc<SharedState>, restart: &Restart, file: &File) {
    read_from(state, file);
    let (hosts_dir, hosts, kit) = (
        restart.hosts_dir.clone(),
        restart.hosts.clone(),
        restart.kit.clone(),
    );
    state
        .agent_source
        .start_added_with(Arc::new(move |_: &str| {
            kit_hosted_stub_runner(hosts_dir.clone(), hosts.clone(), kit.clone())
        }));
}

fn write(file: &File, read: Result<&str, &str>) {
    *file.lock().expect("the file") = read
        .map(|command| vec![("stub".to_string(), command.to_string())])
        .map_err(str::to_string);
}

fn declare(file: &File, agents: &[(&str, &str)]) {
    *file.lock().expect("the file") = Ok(agents
        .iter()
        .map(|(name, command)| ((*name).to_string(), (*command).to_string()))
        .collect());
}

async fn reload(state: &Arc<SharedState>) -> Result<ReloadAgentsResponse, String> {
    handle_daemon_request(DaemonRequest::ReloadAgents, state)
        .await
        .map(|answer| serde_json::from_value(answer).expect("decodes"))
        .map_err(|error| error.message)
}

async fn host_command(restart: &Restart, generation: u64) -> Vec<String> {
    let socket =
        uniji_adapter_host::hosted::host_paths(&restart.hosts_dir, "stub", generation).socket;
    uniji_adapter_host::hosted::status(&socket)
        .await
        .expect("the host answers")
        .command
}

fn declared(state: &SharedState) -> String {
    state.adapter_specs()[0].command.clone()
}

#[test]
fn a_reloaded_command_starts_the_next_session_on_a_host_running_it() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        read_from(&state, &file);
        restart.open_gate();
        let idle = new_session(&state).await;
        let old = host_socket(&restart);
        assert_eq!(reload(&state).await, Ok(ReloadAgentsResponse::default()));
        assert!(new_session(&state).await.starts_with("stub:1:"));

        write(&file, Ok(NEW));
        assert_eq!(
            reload(&state).await.map(|reloaded| reloaded.changed),
            Ok(vec!["stub".to_string()])
        );
        assert_eq!(declared(&state), NEW);
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:2:"), "{fresh}");
        assert_eq!(host_command(&restart, 2).await, ["new-agent", "--acp"]);

        until("the host started with the old command stops", async || {
            !old.exists()
        })
        .await;
        prompt(&state, &idle).await;
        assert_eq!(generation(&state, &idle).await, 2);
    });
}

#[test]
fn a_turn_running_during_a_reload_finishes_on_the_old_host() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        read_from(&state, &file);
        let busy = new_session(&state).await;
        let old = host_socket(&restart);
        prompt_unanswered(&state, &busy).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;

        write(&file, Ok(NEW));
        reload(&state).await.expect("reloads");
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:2:"), "{fresh}");
        tokio::time::sleep(Duration::from_millis(1500)).await;
        assert_eq!(status(&state, &busy).await, SessionState::Running);
        assert!(old.exists(), "the turn keeps its host");

        restart.open_gate();
        until("the turn ends", async || {
            last_stop_reason(&state, &busy).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &busy).await.as_deref(),
            Some("end_turn")
        );
        assert_eq!(generation(&state, &busy).await, 1);
        until("the old host stops", async || !old.exists()).await;
        prompt(&state, &busy).await;
        assert_eq!(generation(&state, &busy).await, 2);
    });
}

#[test]
fn a_configuration_that_does_not_read_leaves_the_commands_as_they_were() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        read_from(&state, &file);
        restart.open_gate();
        new_session(&state).await;

        write(&file, Err("config.toml: agents.stub.command is empty"));
        assert_eq!(
            reload(&state).await,
            Err("config.toml: agents.stub.command is empty".to_string())
        );
        assert_eq!(declared(&state), OLD);
        let next = new_session(&state).await;
        assert!(next.starts_with("stub:1:"), "{next}");
    });
}

#[test]
fn a_daemon_with_nothing_to_reread_refuses_a_reload() {
    let (restart, _file) = rereadable();
    restart.first_daemon(async |state| {
        let refused = reload(&state).await.expect_err("refused");
        assert!(refused.contains("reread"), "{refused}");
        assert_eq!(declared(&state), OLD);
    });
}

#[test]
fn a_command_the_shell_cannot_split_still_retires_the_old_host() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        read_from(&state, &file);
        restart.open_gate();
        new_session(&state).await;

        write(&file, Ok("new-agent 'unclosed"));
        reload(&state).await.expect("reloads");
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:2:"), "{fresh}");
    });
}

/// A client connected to the daemon over a connection of its own, as one on its socket is.
struct Client {
    lines: tokio::io::Lines<BufReader<ReadHalf<DuplexStream>>>,
    write: WriteHalf<DuplexStream>,
    next_id: i64,
    /// What arrived while waiting for an answer, read before the connection.
    pushed: std::collections::VecDeque<Value>,
}

impl Client {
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
            next_id: 1,
            pushed: std::collections::VecDeque::new(),
        };
        let initialize =
            InitializeRequest::uniji_client(Implementation::new("uniji-test", "0.0.0"));
        let answer = connected
            .call(
                method::INITIALIZE,
                serde_json::to_value(initialize).expect("encodes"),
            )
            .await;
        assert!(answer.get("result").is_some(), "{answer}");
        connected
    }

    async fn read(&mut self) -> Value {
        let line = tokio::time::timeout(SOON, self.lines.next_line())
            .await
            .expect("the daemon writes")
            .expect("reads")
            .expect("the daemon did not close");
        serde_json::from_str(&line).expect("json")
    }

    async fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        let frame = json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params});
        self.write
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("writes");
        loop {
            let frame = self.read().await;
            if frame.get("id") == Some(&json!(id)) {
                return frame;
            }
            self.pushed.push_back(frame);
        }
    }

    async fn new_session(&mut self, agent: &str) -> Value {
        let request = NewSessionRequest::default().with_adapter(agent.to_string());
        self.call(
            method::NEW_SESSION,
            serde_json::to_value(request).expect("encodes"),
        )
        .await
    }

    /// The names the next `_sh.uniji/agents/changed` lists.
    async fn agents_changed(&mut self) -> Vec<String> {
        loop {
            let frame = match self.pushed.pop_front() {
                Some(frame) => frame,
                None => self.read().await,
            };
            if frame["method"] == notification::AGENTS_CHANGED {
                return frame["params"]["agents"]
                    .as_array()
                    .unwrap_or_else(|| panic!("a list; got {frame}"))
                    .iter()
                    .map(|agent| agent["name"].as_str().expect("a name").to_string())
                    .collect();
            }
        }
    }
}

fn names(reloaded: &ReloadAgentsResponse) -> [Vec<&str>; 3] {
    [&reloaded.changed, &reloaded.added, &reloaded.removed]
        .map(|names| names.iter().map(String::as_str).collect())
}

#[test]
fn an_added_agent_takes_a_session_from_a_client_connected_before_it() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        adding_from(&state, &restart, &file);
        restart.open_gate();
        let mut client = Client::to(&state).await;
        let refused = client.new_session("other").await;
        assert_eq!(
            refused["error"]["data"]["reason"], "unknownAgent",
            "{refused}"
        );

        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        let reloaded = reload(&state).await.expect("reloads");
        assert_eq!(names(&reloaded), [vec![], vec!["other"], vec![]]);
        assert_eq!(client.agents_changed().await, ["stub", "other"]);

        let created = client.new_session("other").await;
        let session = created["result"]["sessionId"]
            .as_str()
            .unwrap_or_else(|| panic!("{created}"));
        assert!(session.starts_with("other:1:"), "{session}");
        prompt(&state, session).await;
    });
}

#[test]
fn a_removed_agent_takes_no_new_session_and_finishes_its_turn() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        adding_from(&state, &restart, &file);
        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        reload(&state).await.expect("adds other");
        let mut client = Client::to(&state).await;
        let created = client.new_session("other").await;
        let busy = created["result"]["sessionId"]
            .as_str()
            .unwrap_or_else(|| panic!("{created}"))
            .to_string();
        let host = uniji_adapter_host::hosted::host_paths(&restart.hosts_dir, "other", 1).socket;
        prompt_unanswered(&state, &busy).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;

        declare(&file, &[("stub", OLD)]);
        let reloaded = reload(&state).await.expect("reloads");
        assert_eq!(names(&reloaded), [vec![], vec![], vec!["other"]]);
        assert_eq!(client.agents_changed().await, ["stub"]);
        let refused = client.new_session("other").await;
        assert_eq!(
            refused["error"]["data"]["reason"], "unknownAgent",
            "{refused}"
        );
        assert_eq!(status(&state, &busy).await, SessionState::Running);
        assert!(host.exists(), "the turn keeps its host");

        restart.open_gate();
        until("the turn ends", async || {
            last_stop_reason(&state, &busy).await.is_some()
        })
        .await;
        assert_eq!(
            last_stop_reason(&state, &busy).await.as_deref(),
            Some("end_turn")
        );
        until("the removed agent's host stops", async || !host.exists()).await;
    });
}

#[test]
fn an_agent_added_back_continues_its_generations() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        adding_from(&state, &restart, &file);
        restart.open_gate();
        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        reload(&state).await.expect("adds other");
        let mut client = Client::to(&state).await;
        client.new_session("other").await;

        declare(&file, &[("stub", OLD)]);
        reload(&state).await.expect("removes other");
        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        reload(&state).await.expect("adds other back");
        let created = client.new_session("other").await;
        let session = created["result"]["sessionId"]
            .as_str()
            .unwrap_or_else(|| panic!("{created}"));
        assert!(session.starts_with("other:2:"), "{session}");
    });
}

#[test]
fn a_daemon_given_no_way_to_start_an_added_agent_refuses_the_reload() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        read_from(&state, &file);
        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        let refused = reload(&state).await.expect_err("refused");
        assert!(refused.contains("other"), "{refused}");
        assert_eq!(state.adapter_specs().len(), 1);
    });
}

#[test]
fn a_reload_that_moves_nothing_tells_no_client() {
    let (restart, file) = rereadable();
    restart.first_daemon(async |state| {
        read_from(&state, &file);
        let mut client = Client::to(&state).await;
        reload(&state).await.expect("reloads");
        client.call(method::LIST_AGENTS, json!({})).await;
        assert!(
            client
                .pushed
                .iter()
                .all(|frame| frame["method"] != notification::AGENTS_CHANGED),
            "{:?}",
            client.pushed
        );
    });
}

#[test]
fn an_agent_added_after_a_restart_mints_past_its_restored_sessions() {
    let (restart, file) = rereadable();
    let first = restart.first_daemon(async |state| {
        adding_from(&state, &restart, &file);
        restart.open_gate();
        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        reload(&state).await.expect("adds other");
        let mut client = Client::to(&state).await;
        let created = client.new_session("other").await;
        created["result"]["sessionId"]
            .as_str()
            .unwrap_or_else(|| panic!("{created}"))
            .to_string()
    });
    assert!(first.starts_with("other:1:"), "{first}");

    declare(&file, &[("stub", OLD)]);
    restart.second_daemon(async |state, _| {
        adding_from(&state, &restart, &file);
        declare(&file, &[("stub", OLD), ("other", OTHER)]);
        reload(&state).await.expect("adds other");
        let mut client = Client::to(&state).await;
        let created = client.new_session("other").await;
        let session = created["result"]["sessionId"]
            .as_str()
            .unwrap_or_else(|| panic!("{created}"));
        assert!(!session.starts_with("other:1:"), "{session}");
    });
}
