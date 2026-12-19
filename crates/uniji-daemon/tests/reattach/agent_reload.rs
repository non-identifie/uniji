//! A declared agent's command changed under a running daemon, which is asked to reread
//! it: new work goes to a host started with the new command.

use uniji_config::DeclaredAdapter;
use uniji_daemon::ipc::handle_daemon_request;
use uniji_protocol::daemon::ReloadAgentsResponse;

use super::*;

const OLD: &str = "old-agent --acp";
const NEW: &str = "new-agent --acp";

/// What the configuration file reads as: the `stub` command, or why it does not read.
type File = Arc<Mutex<Result<String, String>>>;

/// A gated restart whose stub is declared as [`OLD`] and reread from `File`.
fn rereadable() -> (Restart, File) {
    let mut restart = Restart::gated();
    restart.kit.command = shell_words::split(OLD).expect("a command");
    (restart, Arc::new(Mutex::new(Ok(OLD.to_string()))))
}

fn read_from(state: &Arc<SharedState>, file: &File) {
    let file = file.clone();
    state.agent_source.set(Arc::new(move || {
        let read = file.lock().expect("the file").clone();
        read.map(|command| vec![DeclaredAdapter::new("stub", command)])
            .map_err(|error| anyhow::anyhow!(error))
    }));
}

fn write(file: &File, read: Result<&str, &str>) {
    *file.lock().expect("the file") = read.map(str::to_string).map_err(str::to_string);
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
