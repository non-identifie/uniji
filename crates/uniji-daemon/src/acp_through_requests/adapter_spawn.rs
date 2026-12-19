use std::path::{Path, PathBuf};

use uniji_adapter_host::hosted::AdapterSpawn;
use uniji_protocol::initialize::AdvertisedAgent;

use crate::acp::{command_runner, command_runners};
use crate::adapter_env::AdapterEnv;
use crate::testing::harness;

#[tokio::test]
async fn a_spawned_adapter_is_told_its_socket_name_and_generation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let seen = dir.path().join("seen");
    let command = format!(
        "sh -c 'printf \"%s %s %s\\n\" \"$UNIJI_SOCKET\" \"$UNIJI_ADAPTER\" \"$UNIJI_GENERATION\" >> {}'",
        seen.display()
    );
    let runner = command_runner(
        command,
        PathBuf::from("/tmp/uniji-declared.sock"),
        AdapterSpawn::Direct,
    );
    let (state, _events) = harness(vec![("echoer".to_string(), runner)]);

    for _ in 0..2 {
        let request = uniji_protocol::request::ClientRequest::NewSession(
            uniji_protocol::session::NewSessionRequest::default(),
        );
        assert!(
            crate::ipc::handle_request(request, &state).await.is_err(),
            "an adapter that exits before initialize fails its session"
        );
    }

    assert_eq!(
        std::fs::read_to_string(&seen).expect("the adapter ran"),
        "/tmp/uniji-declared.sock echoer 1\n/tmp/uniji-declared.sock echoer 2\n",
        "the respawn carries the next generation"
    );
}

async fn spawned_prompt_suggestion_env(env: &AdapterEnv, adapter: &str) -> String {
    let dir = tempfile::tempdir().expect("tempdir");
    let seen = dir.path().join("seen");
    let command = format!(
        "sh -c 'printf \"%s\" \"${{{}-unset}}\" > {}'",
        crate::adapter_env::FORCE_PROMPT_SUGGESTIONS,
        seen.display()
    );
    let specs = vec![AdvertisedAgent::new(adapter, command)];
    let runners = command_runners(
        &specs,
        env,
        Path::new("/tmp/uniji-declared.sock"),
        &AdapterSpawn::Direct,
    );
    let (state, _events) = crate::testing::harness_with_specs(runners, specs);
    let request = uniji_protocol::request::ClientRequest::NewSession(
        uniji_protocol::session::NewSessionRequest::default(),
    );
    assert!(
        crate::ipc::handle_request(request, &state).await.is_err(),
        "an adapter that exits before initialize fails its session"
    );
    std::fs::read_to_string(&seen).expect("the adapter ran")
}

#[tokio::test]
async fn force_prompt_suggestions_reaches_only_the_adapter_that_sets_it() {
    let forcing_claude = AdapterEnv::forcing_prompt_suggestions(["claude".to_string()]);
    let inherited = std::env::var(crate::adapter_env::FORCE_PROMPT_SUGGESTIONS)
        .unwrap_or_else(|_| "unset".to_string());

    assert_eq!(
        spawned_prompt_suggestion_env(&forcing_claude, "claude").await,
        "true"
    );
    assert_eq!(
        spawned_prompt_suggestion_env(&forcing_claude, "codex").await,
        inherited,
        "another adapter's environment is left as it was"
    );
    assert_eq!(
        spawned_prompt_suggestion_env(&AdapterEnv::default(), "claude").await,
        inherited,
        "off, the adapter's environment is left as it was"
    );
}

#[tokio::test]
async fn an_adapter_that_dies_before_initialize_has_its_stderr_in_the_refusal() {
    let command = "sh -c 'echo no space left on device >&2; exit 1'".to_string();
    let runner = command_runner(
        command,
        PathBuf::from("/tmp/uniji-declared.sock"),
        AdapterSpawn::Direct,
    );
    let (state, _events) = harness(vec![("dying".to_string(), runner)]);

    let request = uniji_protocol::request::ClientRequest::NewSession(
        uniji_protocol::session::NewSessionRequest::default(),
    );
    let refusal = crate::ipc::handle_request(request, &state)
        .await
        .expect_err("an adapter that exits before initialize fails its session");

    assert!(
        format!("{refusal:?}").contains("no space left on device"),
        "got {refusal:?}"
    );
}
