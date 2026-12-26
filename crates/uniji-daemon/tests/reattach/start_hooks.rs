//! `SessionStart` across the restart, where every bind is one of a session that already is.

use uniji_daemon::restore::Unsettled;
use uniji_daemon::testing::{boot_restored_declaring, boot_restored_hooked};

use super::*;

/// The second daemon, with the hooks `restart` declares where it does.
pub(super) async fn boot(
    restart: &Restart,
    specs: Vec<AdvertisedAgent>,
) -> (Arc<SharedState>, Unsettled) {
    let (dir, adapters) = (&restart.sessions_dir, restart.adapters());
    if restart.hooks.is_empty() {
        boot_restored_declaring(dir, adapters, specs).await
    } else {
        boot_restored_hooked(dir, adapters, restart.hooks.clone()).await
    }
}

/// Each would send a new session a prompt, and the command logs what it read first.
fn asking_hooks(log: &std::path::Path) -> Vec<uniji_config::Hook> {
    let script = format!(
        r#"cat >> {0}; echo >> {0}; echo '{{"decision": "continue", "reason": "from a hook"}}'"#,
        shell_words::quote(log.to_str().expect("UTF-8"))
    );
    let command = serde_json::Value::from(format!("sh -c {}", shell_words::quote(&script)));
    let source = format!(
        "[[hooks]]\nevent = \"SessionStart\"\ncommand = {command}\n\
         [[hooks]]\nevent = \"SessionStart\"\nfollowup = \"from a hook\"\n"
    );
    uniji_config::UserConfig::parse(&source, std::path::Path::new("config.toml"))
        .expect("the file is accepted")
        .hooks
}

async fn until_prompts(restart: &Restart, count: usize) {
    until("the agent has the prompts", async || {
        restart.kit.prompts.prompts().len() >= count
    })
    .await;
}

fn hooks_prompts(restart: &Restart) -> usize {
    let prompts = format!("{:?}", restart.kit.prompts.prompts());
    prompts.matches("from a hook").count()
}

#[test]
fn a_resume_after_a_restart_raises_a_start_and_spends_no_turn() {
    let mut restart = Restart::gated();
    restart.open_gate();
    let log = restart.sessions_dir.with_file_name("starts");
    restart.hooks = asking_hooks(&log);
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the turn ends", async || turn_ends(&state, &id).await == 1).await;
        id
    });
    restart.lose_hosts();

    restart.second_daemon(async |state, _report| {
        prompt_unanswered(&state, &id).await;
        until("the turn ends", async || turn_ends(&state, &id).await == 2).await;
        until("the hook read its input", async || {
            std::fs::read_to_string(&log).is_ok_and(|read| read.ends_with('\n'))
        })
        .await;
        prompt_unanswered(&state, &id).await;
        until_prompts(&restart, 3).await;
        until("the turn ends", async || turn_ends(&state, &id).await == 3).await;
    });

    let read = std::fs::read_to_string(&log).expect("reads");
    let starts: Vec<serde_json::Value> = read
        .lines()
        .map(|line| serde_json::from_str(line).expect("JSON"))
        .collect();
    assert_eq!(starts.len(), 1, "{read}");
    assert_eq!(starts[0]["source"], "resume");
    assert_eq!(starts[0]["session"]["sessionId"], id.as_str());
    assert_eq!(hooks_prompts(&restart), 0);
}

#[test]
fn an_agent_that_outlived_the_daemon_starts_nothing() {
    let mut restart = Restart::gated();
    restart.open_gate();
    let log = restart.sessions_dir.with_file_name("starts");
    restart.hooks = asking_hooks(&log);
    let id = restart.first_daemon(async |state| {
        let id = new_session(&state).await;
        prompt_unanswered(&state, &id).await;
        until("the turn ends", async || turn_ends(&state, &id).await == 1).await;
        id
    });

    restart.second_daemon(async |state, report| {
        assert_eq!(report.bound, vec![id.clone()]);
        prompt_unanswered(&state, &id).await;
        until("the turn ends", async || turn_ends(&state, &id).await == 2).await;
    });

    assert!(!log.exists(), "the agent never stopped");
    assert_eq!(hooks_prompts(&restart), 0);
}
