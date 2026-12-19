//! An adapter upgraded in place, its command unchanged: the host that loaded the
//! older one retires once the work it holds ends.

use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;
use std::time::SystemTime;

use super::background_work::{background, background_task_state, leave_background_shell};
use super::*;

/// A gated restart whose stub is declared, and reports itself, as a program
/// written before any host starts.
fn upgradable() -> (Restart, PathBuf) {
    let mut restart = Restart::gated();
    let program = restart.sessions_dir.with_file_name("agent");
    std::fs::write(&program, "#!/bin/sh\n").expect("the program is written");
    std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).expect("chmod");
    touch(&program, SystemTime::now() - Duration::from_secs(60));
    let command = program.to_string_lossy().into_owned();
    restart.kit.command = vec![command.clone()];
    restart.declared = Some(command);
    (restart, program)
}

fn touch(path: &Path, at: SystemTime) {
    std::fs::File::options()
        .write(true)
        .open(path)
        .and_then(|file| file.set_modified(at))
        .expect("touched");
}

/// Replaces the program in place, as an upgrade does.
fn upgrade(program: &Path) {
    std::fs::write(program, "#!/bin/sh\n# upgraded\n").expect("the program is rewritten");
    let upgraded = SystemTime::now();
    touch(program, upgraded);
    until_the_kernel_clock_passes(upgraded, &program.with_file_name("clock"));
}

/// Linux stamps a new socket from a coarse clock that can trail `SystemTime::now()`,
/// so a host bound right after the upgrade would read as older than the program.
fn until_the_kernel_clock_passes(at: SystemTime, probe: &Path) {
    let deadline = std::time::Instant::now() + Duration::from_secs(5);
    loop {
        let _ = std::fs::remove_file(probe);
        std::fs::write(probe, "").expect("the probe is written");
        let stamped = std::fs::metadata(probe)
            .and_then(|metadata| metadata.modified())
            .expect("the probe's mtime");
        if stamped > at {
            return;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the kernel clock never passed {at:?}"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// Longer than a retiring host takes to let go of an idle session.
const PAST_A_DRAIN_POLL: Duration = Duration::from_millis(1500);

#[test]
fn an_upgraded_adapter_starts_the_next_session_on_a_fresh_host() {
    let (restart, program) = upgradable();
    restart.first_daemon(async |state| {
        restart.open_gate();
        let idle = new_session(&state).await;
        let old = host_socket(&restart);
        let unchanged = new_session(&state).await;
        assert!(unchanged.starts_with("stub:1:"), "{unchanged}");

        upgrade(&program);
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:2:"), "{fresh}");

        until("the upgraded host stops", async || !old.exists()).await;
        assert_eq!(status(&state, &idle).await, SessionState::Asleep);
        prompt(&state, &idle).await;
        assert_eq!(generation(&state, &idle).await, 2);
    });
}

#[test]
fn an_upgraded_adapter_takes_an_open_idle_session_at_its_next_prompt() {
    let (restart, program) = upgradable();
    restart.first_daemon(async |state| {
        restart.open_gate();
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        let acp = acp_session_id(&state, &id).await;
        let old = host_socket(&restart);

        upgrade(&program);
        assert_eq!(status(&state, &id).await, SessionState::Idle);
        prompt(&state, &id).await;
        assert_eq!(generation(&state, &id).await, 2);
        assert_eq!(acp_session_id(&state, &id).await, acp);
        assert_eq!(turn_ends(&state, &id).await, 2);
        until("the upgraded host stops", async || !old.exists()).await;
    });
}

#[test]
fn a_prompt_queued_behind_a_running_turn_stays_on_the_upgraded_host() {
    let (restart, program) = upgradable();
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let old = host_socket(&restart);
        prompt_unanswered(&state, &id).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;

        upgrade(&program);
        let queued = tokio::spawn({
            let (state, id) = (state.clone(), id.clone());
            async move {
                handle_request(
                    ClientRequest::Prompt(PromptRequest::text(id, "again".to_string())),
                    &state,
                )
                .await
            }
        });
        tokio::time::sleep(PAST_A_DRAIN_POLL).await;
        assert_eq!(generation(&state, &id).await, 1);
        assert!(old.exists(), "the running turn keeps its host");

        restart.open_gate();
        queued
            .await
            .expect("the prompt task")
            .expect("the prompt is queued");
        until("both turns end", async || turn_ends(&state, &id).await == 2).await;
        assert_eq!(restart.kit.prompts.prompts().len(), 2);
        assert_eq!(generation(&state, &id).await, 1);
        until("the upgraded host stops", async || !old.exists()).await;
        prompt(&state, &id).await;
        assert_eq!(generation(&state, &id).await, 2);
    });
}

#[test]
fn a_prompt_beside_background_work_stays_on_the_upgraded_host() {
    let (restart, program) = upgradable();
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let old = host_socket(&restart);
        let acp = leave_background_shell(&restart, &state, &id).await;
        let old_agent = restart.wake().pinned();

        upgrade(&program);
        prompt(&state, &id).await;
        assert_eq!(generation(&state, &id).await, 1);
        assert_eq!(background(&state, &id).await, Some(1));
        assert!(old.exists(), "the background work keeps its host");

        old_agent
            .raw(&acp, &background_task_state("completed"))
            .expect("completes");
        until("the upgraded host stops", async || !old.exists()).await;
        prompt(&state, &id).await;
        assert_eq!(generation(&state, &id).await, 2);
    });
}

#[test]
fn a_turn_in_flight_finishes_on_the_upgraded_host_and_the_next_runs_on_a_fresh_one() {
    let (restart, program) = upgradable();
    restart.first_daemon(async |state| {
        let busy = new_session(&state).await;
        let old = host_socket(&restart);
        prompt_unanswered(&state, &busy).await;
        until("the stub has the prompt", async || {
            restart.kit.prompts.prompts().len() == 1
        })
        .await;

        upgrade(&program);
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:2:"), "{fresh}");
        tokio::time::sleep(PAST_A_DRAIN_POLL).await;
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
        until("the upgraded host stops", async || !old.exists()).await;
        assert_eq!(status(&state, &busy).await, SessionState::Asleep);
        prompt(&state, &busy).await;
        assert_eq!(generation(&state, &busy).await, 2);
    });
}

#[test]
fn background_work_keeps_the_upgraded_host_until_it_ends() {
    let (restart, program) = upgradable();
    restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        let old = host_socket(&restart);
        let acp = leave_background_shell(&restart, &state, &id).await;
        let old_agent = restart.wake().pinned();

        upgrade(&program);
        let fresh = new_session(&state).await;
        assert!(fresh.starts_with("stub:2:"), "{fresh}");
        tokio::time::sleep(PAST_A_DRAIN_POLL).await;
        assert_eq!(status(&state, &id).await, SessionState::Idle);
        assert_eq!(generation(&state, &id).await, 1);
        assert_eq!(background(&state, &id).await, Some(1));
        assert!(old.exists(), "the background work keeps its host");

        old_agent
            .raw(&acp, &background_task_state("completed"))
            .expect("completes");
        until("the upgraded host stops", async || !old.exists()).await;
        assert_eq!(background(&state, &id).await, None);
        assert_eq!(status(&state, &id).await, SessionState::Asleep);
        prompt(&state, &id).await;
        assert_eq!(generation(&state, &id).await, 2);
    });
}

#[test]
fn a_restart_retires_a_host_whose_adapter_was_upgraded() {
    let (restart, program) = upgradable();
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
    upgrade(&program);
    let socket = host_socket(&restart);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.retiring, vec![("stub".to_string(), 1)]);
        assert_eq!(report.adopted, Vec::<(String, u64)>::new());
        assert_eq!(status(&state, &idle).await, SessionState::Asleep);
        assert_eq!(status(&state, &busy).await, SessionState::Running);
        let fresh = new_session(&state).await;
        assert!(generation(&state, &fresh).await >= 2, "{fresh}");

        restart.open_gate();
        until("the turn ends", async || {
            last_stop_reason(&state, &busy).await.is_some()
        })
        .await;
        until("the upgraded host stops", async || !socket.exists()).await;
        assert_eq!(status(&state, &busy).await, SessionState::Asleep);
    });
}

#[test]
fn a_host_whose_adapter_is_unchanged_is_adopted() {
    let (restart, _program) = upgradable();
    restart.first_daemon(async |state| {
        restart.open_gate();
        new_session(&state).await;
    });
    restart.second_daemon(async |_, report| {
        assert_eq!(report.adopted, vec![("stub".to_string(), 1)]);
        assert_eq!(report.retiring, Vec::<(String, u64)>::new());
    });
}

#[test]
fn a_restart_keeps_an_upgraded_host_holding_only_background_work() {
    let (restart, program) = upgradable();
    let (id, acp, old_agent) = restart.first_daemon(async |state| {
        // Each stub mints ACP ids from one, so the fresh host's first id is this one's.
        new_session(&state).await;
        let id = new_session(&state).await;
        let acp = leave_background_shell(&restart, &state, &id).await;
        let old_agent = restart.wake().pinned();
        upgrade(&program);
        new_session(&state).await;
        (id, acp, old_agent)
    });
    let old = host_socket(&restart);
    restart.second_daemon(async |state, report| {
        assert_eq!(report.retiring, vec![("stub".to_string(), 1)]);
        assert_eq!(report.adopted, vec![("stub".to_string(), 2)]);
        assert!(report.bound.contains(&id), "{report:?}");
        tokio::time::sleep(PAST_A_DRAIN_POLL).await;
        assert_eq!(background(&state, &id).await, Some(1));
        assert!(old.exists(), "the background work keeps its host");

        old_agent
            .raw(&acp, &background_task_state("completed"))
            .expect("completes");
        until("the upgraded host stops", async || !old.exists()).await;
        assert_eq!(status(&state, &id).await, SessionState::Asleep);
    });
}
