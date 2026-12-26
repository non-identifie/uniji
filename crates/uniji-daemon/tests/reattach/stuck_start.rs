//! An agent that never answered `initialize` across the restart.

use std::time::Instant;

use uniji_daemon::testing::boot_restored;

use super::*;

#[test]
fn a_session_whose_agent_never_initialized_is_prompted_again_on_a_fresh_host() {
    let mut restart = Restart::new();
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt(&state, &id).await;
        id
    });
    restart.lose_hosts();

    let asked = Gate::closed();
    restart.kit.never_initializes = Some(asked.clone());
    restart.second_daemon(async |state, _| {
        let prompted = id.clone();
        tokio::spawn(async move { prompt_unanswered(&state, &prompted).await });
        tokio::time::timeout(SOON, asked.wait())
            .await
            .expect("the agent is asked to initialize");
    });
    let stuck = uniji_adapter_host::hosted::host_paths(&restart.hosts_dir, "stub", 2).socket;
    assert!(stuck.exists(), "the stuck agent's host outlives its daemon");

    restart.kit.never_initializes = None;
    restart.second_daemon(async |state, report| {
        assert_eq!(report.stopped, vec![stuck.clone()]);
        assert_eq!(report.adopted, Vec::new());
        prompt(&state, &id).await;
        assert_eq!(generation(&state, &id).await, 3);
    });
}

#[test]
fn several_agents_that_never_initialized_are_waited_on_together() {
    let restart = Restart::new();
    let names = ["one", "two", "three"];
    let hosts: Vec<HostedStub> = names
        .iter()
        .map(|name| {
            let kit = HostedKit {
                never_initializes: Some(Gate::closed()),
                ..HostedKit::default()
            };
            HostedStub::with_kit(&restart.hosts_dir, name, 1, kit)
        })
        .collect();
    let adapters = names.map(|name| {
        let runner = kit_hosted_stub_runner(
            restart.hosts_dir.clone(),
            restart.hosts.clone(),
            HostedKit::default(),
        );
        (name.to_string(), runner)
    });

    runtime().block_on(async {
        let (state, unsettled) = boot_restored(&restart.sessions_dir, adapters.into()).await;
        let started = Instant::now();
        let report = resume_last_run(&state, &restart.hosts_dir, unsettled).await;
        assert_eq!(report.stopped.len(), hosts.len(), "{report:?}");
        assert!(
            started.elapsed() < Duration::from_secs(9),
            "{:?}",
            started.elapsed()
        );
    });
}
