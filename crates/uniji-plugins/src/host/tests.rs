//! The life of a plugin's process. The processes are real; the time the waits are read against
//! is the test's to move.

use std::os::unix::fs::PermissionsExt as _;
use std::path::Path;

use serde_json::{Value, json};
use uniji_config::{Instance, UserConfig};

use super::*;
use crate::restarts::{STEADY, WAITS};

/// Says where it runs and stays.
const STAYS: &str = r#"echo $$ >> "$PLUGIN_DATA/starts"; exec sleep 600"#;
const FAILS: &str = r#"echo $$ >> "$PLUGIN_DATA/starts"; exit 3"#;

struct Home {
    dir: tempfile::TempDir,
    source: AgentPlugins,
    tokens: Arc<PluginTokens>,
    board: Arc<Board>,
    supervisor: Supervisor,
    now: Instant,
}

impl Drop for Home {
    fn drop(&mut self) {
        let plugins = self.supervisor.plugins.values();
        for kept in plugins.chain(&self.supervisor.leaving) {
            if let Phase::Running(run) | Phase::Ending { run, .. } = &kept.phase {
                let _ = kill_process_group(run.group, Signal::KILL);
            }
        }
    }
}

fn part(process: &Value) -> Value {
    json!({"requires": "*", "process": process})
}

fn runs() -> Value {
    part(&json!({"command": "./run"}))
}

impl Home {
    fn new() -> Self {
        Self::configured("")
    }

    fn configured(config: &str) -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let daemon = dir.path().join("daemon");
        let config = UserConfig::parse(config, Path::new("/config.toml")).expect("the file holds");
        let source = AgentPlugins::at(dir.path().join("plugins"), dir.path().join("agents-data"))
            .of_daemon(daemon.clone(), semver::Version::new(0, 3, 0))
            .with_settings(&config.plugins, &Instance::at(daemon).secrets());
        let (tokens, board) = <(Arc<PluginTokens>, Arc<Board>)>::default();
        let supervisor = Supervisor::new(
            source.clone(),
            dir.path().join("uniji.sock"),
            tokens.clone(),
            board.clone(),
        );
        Self {
            dir,
            source,
            tokens,
            board,
            supervisor,
            now: Instant::now(),
        }
    }

    /// One plugin installed, approved and started.
    async fn running(script: &str) -> Self {
        let mut home = Self::new();
        home.install("p", &runs(), script);
        home.approve();
        home.look();
        home.until("it runs", |home| home.starts() == 1).await;
        home
    }

    fn install(&self, folder: &str, part: &Value, script: &str) {
        let root = self.dir.path().join("plugins").join(folder);
        std::fs::create_dir_all(&root).expect("a folder");
        self.declare(folder, part);
        write_program(&root.join("run"), script);
    }

    fn declare(&self, folder: &str, part: &Value) {
        let manifest = json!({
            "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
            "name": folder,
            "extensions": {"app.uniji": part},
        });
        let path = self
            .dir
            .path()
            .join("plugins")
            .join(folder)
            .join("plugin.json");
        std::fs::write(path, manifest.to_string()).expect("writes");
    }

    fn approve(&self) {
        for plugin in self.source.read().installed {
            let approved = self.source.approvals().approve(&plugin, None);
            approved.expect("is kept");
        }
    }

    fn look(&mut self) {
        self.supervisor.look(self.now);
    }

    fn pass(&mut self, time: Duration) {
        self.now += time;
        self.supervisor.tend(self.now);
    }

    fn data(&self, file: &str) -> String {
        let plugins = self.dir.path().join("daemon/plugins/p");
        std::fs::read_to_string(plugins.join(file)).unwrap_or_default()
    }

    /// How many times the plugin's program ran.
    fn starts(&self) -> usize {
        self.data("starts").lines().count()
    }

    fn state(&self) -> PluginState {
        self.board.listing().plugins[0].state
    }

    fn token(&self) -> Option<String> {
        self.tokens.running().keys().next().cloned()
    }

    /// Takes in what ends, at one moment, until `holds`.
    async fn until(&mut self, what: &str, holds: impl Fn(&Self) -> bool) {
        for _ in 0..2_000 {
            self.supervisor.tend(self.now);
            if holds(self) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("never: {what}; {:?}", self.board.listing());
    }
}

fn write_program(path: &Path, script: &str) {
    std::fs::write(path, format!("#!/bin/sh\n{script}\n")).expect("writes");
    let executable = std::fs::Permissions::from_mode(0o755);
    std::fs::set_permissions(path, executable).expect("is executable");
}

fn lives(pid: &str) -> bool {
    let pid = pid.trim().parse().ok().and_then(Pid::from_raw);
    rustix::process::test_kill_process(pid.expect("a process id")).is_ok()
}

#[tokio::test]
async fn an_approved_process_is_started_with_all_it_is_given() {
    let mut home = Home::configured("[plugins.p.settings]\nfolder = \"/notes\"\n");
    let mut declared = part(&json!({
        "command": "./run", "args": ["${PLUGIN_ROOT}/a", "${PLUGIN_DATA}/b", "two words"],
    }));
    declared["settings"] =
        json!({"folder": {"type": "string", "title": "Folder", "description": "Where."}});
    let script = r#"
        for each in "$PWD" "$PLUGIN_ROOT" "$PLUGIN_DATA" "$UNIJI_SOCKET" "$UNIJI_PLUGIN_TOKEN" \
            "$UNIJI_PLUGIN_SETTINGS" "$@"; do echo "$each"; done > "$PLUGIN_DATA/writing"
        mv "$PLUGIN_DATA/writing" "$PLUGIN_DATA/given"
        exec sleep 600"#;
    home.install("p", &declared, script);
    home.approve();
    home.look();
    home.until("it says what it was given", |home| {
        !home.data("given").is_empty()
    })
    .await;

    let root = std::fs::canonicalize(home.dir.path().join("plugins/p")).expect("is there");
    let data = home.dir.path().join("daemon/plugins/p");
    let given = home.data("given");
    let given: Vec<&str> = given.lines().collect();
    assert_eq!(std::fs::canonicalize(given[0]).expect("is there"), root);
    assert_eq!(given[1], root.to_string_lossy());
    assert_eq!(given[2], data.to_string_lossy());
    assert_eq!(
        given[3],
        home.dir.path().join("uniji.sock").to_string_lossy()
    );
    assert_eq!(Some(given[4]), home.token().as_deref());
    assert_eq!(given[5], r#"{"folder":"/notes"}"#);
    assert_eq!(given[6], format!("{}/a", root.display()));
    assert_eq!(given[7], format!("{}/b", data.display()));
    assert_eq!(given[8], "two words");
    assert_eq!(home.state(), PluginState::Running);
}

#[tokio::test]
async fn a_plugin_that_declares_no_process_starts_nothing() {
    let mut home = Home::new();
    let hook = json!({"event": "Stop", "command": "./run"});
    home.install("p", &json!({"requires": "*", "hooks": [hook]}), STAYS);
    home.approve();
    home.look();
    assert_eq!(home.token(), None);
    assert_eq!(home.supervisor.due(home.now), None);
    assert_eq!(home.state(), PluginState::Loaded);
    assert_eq!(home.board.hooks()[0].hooks.len(), 1);
}

#[tokio::test]
async fn a_process_waits_for_its_approval_and_starts_once_it_has_it() {
    let mut home = Home::new();
    home.install("p", &runs(), STAYS);
    home.look();
    assert_eq!(home.token(), None);
    assert_eq!(home.state(), PluginState::WaitingForApproval);
    assert_eq!(home.board.listing().plugins[0].unapproved, ["./run"]);

    home.approve();
    home.look();
    home.until("it runs", |home| home.starts() == 1).await;
}

#[tokio::test]
async fn a_changed_command_ends_the_process_and_asks_again() {
    let mut home = Home::running(STAYS).await;
    let first = home.data("starts");
    home.declare("p", &part(&json!({"command": "./run", "args": ["more"]})));
    home.look();
    assert_eq!(
        home.state(),
        PluginState::Running,
        "a change is read twice first"
    );
    home.look();
    assert_eq!(home.state(), PluginState::WaitingForApproval);
    home.until("the first is gone", |_| !lives(&first)).await;
    assert_eq!(home.starts(), 1);

    home.approve();
    home.look();
    home.until("it runs again", |home| home.starts() == 2).await;
}

#[tokio::test]
async fn a_change_that_is_no_new_command_starts_it_again_unasked() {
    let mut home = Home::running(STAYS).await;
    let mut declared = runs();
    declared["requires"] = json!(">=0.2.0");
    home.declare("p", &declared);
    home.look();
    home.look();
    home.until("it runs again", |home| home.starts() == 2).await;
    assert_eq!(home.state(), PluginState::Running);
}

#[tokio::test]
async fn a_replaced_program_is_started_again_once_two_looks_read_it() {
    let mut home = Home::running(STAYS).await;
    let program = home.dir.path().join("plugins/p/run");
    let beside = program.with_extension("new");
    write_program(&beside, STAYS);
    std::fs::rename(beside, program).expect("replaces it");
    home.look();
    home.supervisor.tend(home.now);
    assert_eq!(home.token().map(|_| home.starts()), Some(1));
    home.look();
    home.until("it runs again", |home| home.starts() == 2).await;
    home.look();
    home.look();
    assert!(matches!(
        home.supervisor.plugins["p"].phase,
        Phase::Running(_)
    ));
}

#[tokio::test]
async fn a_process_that_dies_is_started_a_bounded_number_of_times_then_left_failed() {
    let mut home = Home::new();
    home.install("p", &runs(), FAILS);
    home.approve();
    home.look();
    for (restarts, wait) in WAITS.into_iter().enumerate() {
        home.until("it waits", |home| {
            matches!(home.supervisor.plugins["p"].phase, Phase::Waiting { .. })
        })
        .await;
        assert_eq!(home.starts(), restarts + 1);
        assert_eq!(home.state(), PluginState::Restarting);
        assert_eq!(home.supervisor.due(home.now), Some(home.now + wait));
        home.pass(
            wait.checked_sub(Duration::from_millis(1))
                .expect("is longer"),
        );
        assert_eq!(home.token(), None, "it is not started early");
        home.pass(Duration::from_millis(1));
        assert!(home.token().is_some(), "it is started on time");
    }
    home.until("it is given up", |home| home.state() == PluginState::Failed)
        .await;
    assert_eq!(home.starts(), WAITS.len() + 1);
    let detail = home.board.listing().plugins[0].detail.clone();
    assert!(detail.is_some_and(|why| why.contains('3')));

    home.look();
    home.pass(STEADY);
    assert_eq!(home.token(), None);
    assert_eq!(home.supervisor.due(home.now), None);

    home.approve();
    home.look();
    assert!(home.token().is_some(), "approving again tries again");
}

#[tokio::test]
async fn a_process_that_ends_with_success_is_not_started_again() {
    let mut home = Home::new();
    home.install("p", &runs(), "exit 0");
    home.approve();
    home.look();
    home.until("it ended", |home| home.state() == PluginState::Ended)
        .await;
    home.pass(STEADY);
    home.look();
    assert_eq!(home.token(), None);
}

#[tokio::test]
async fn a_program_that_is_not_there_counts_as_a_failure() {
    let mut home = Home::new();
    home.install(
        "p",
        &part(&json!({"command": "no-such-program-anywhere"})),
        "",
    );
    home.approve();
    home.look();
    assert_eq!(home.state(), PluginState::Restarting);
    let detail = home.board.listing().plugins[0].detail.clone();
    assert!(detail.is_some_and(|why| why.contains("uniji plugin approve p")));
}

#[tokio::test]
async fn a_removed_folder_ends_the_process_and_what_it_started() {
    let mut home = Home::running(
        r#"sleep 600 & echo $! > "$PLUGIN_DATA/child"; echo $$ >> "$PLUGIN_DATA/starts"; wait"#,
    )
    .await;
    let (own, child) = (home.data("starts"), home.data("child"));
    assert!(lives(&own) && lives(&child));
    std::fs::remove_dir_all(home.dir.path().join("plugins/p")).expect("is removed");
    home.look();
    assert_eq!(home.board.listing().plugins, []);
    assert_eq!(home.token(), None);
    home.until("both are gone", |home| {
        !lives(&own) && !lives(&child) && home.supervisor.leaving.is_empty()
    })
    .await;
}

#[tokio::test]
async fn a_revoked_approval_ends_the_process() {
    let mut home = Home::running(STAYS).await;
    let own = home.data("starts");
    let approvals = home.source.approvals();
    assert!(approvals.revoke("p").expect("is written"));
    home.look();
    assert_eq!(home.state(), PluginState::WaitingForApproval);
    home.until("it is gone", |_| !lives(&own)).await;
}

#[tokio::test]
async fn a_process_that_will_not_end_is_killed_once_its_time_is_over() {
    let mut home = Home::running(
        r#"trap '' TERM; echo $$ >> "$PLUGIN_DATA/starts"; while :; do sleep 0.05; done"#,
    )
    .await;
    let own = home.data("starts");
    std::fs::remove_dir_all(home.dir.path().join("plugins/p")).expect("is removed");
    home.look();
    home.pass(
        TO_END
            .checked_sub(Duration::from_millis(1))
            .expect("is longer"),
    );
    assert!(lives(&own));
    home.pass(Duration::from_millis(1));
    home.until("it is killed", |_| !lives(&own)).await;
}

#[tokio::test]
async fn what_a_dead_process_left_is_ended_before_it_is_started_again() {
    let mut home = Home::running(
        r#"sleep 600 & echo $! > "$PLUGIN_DATA/child"; echo $$ >> "$PLUGIN_DATA/starts"; wait"#,
    )
    .await;
    let child = home.data("child");
    let own = home
        .data("starts")
        .trim()
        .parse()
        .ok()
        .and_then(Pid::from_raw);
    rustix::process::kill_process(own.expect("a process id"), Signal::KILL).expect("is killed");
    home.until("it waits", |home| {
        matches!(home.supervisor.plugins["p"].phase, Phase::Waiting { .. })
    })
    .await;
    assert!(!lives(&child));
    home.pass(WAITS[0]);
    home.until("it runs again", |home| home.starts() == 2).await;
}

#[tokio::test]
async fn every_process_ends_with_the_daemon() {
    let mut home = Home::running(STAYS).await;
    let own = home.data("starts");
    home.supervisor.end_all().await;
    assert!(!lives(&own));
    assert_eq!(home.token(), None);
}

#[tokio::test]
async fn a_process_that_cannot_be_ended_does_not_hold_the_daemon() {
    let mut home = Home::running(STAYS).await;
    let own = home.data("starts");
    let Phase::Running(run) = &mut home.supervisor.plugins.get_mut("p").expect("is kept").phase
    else {
        panic!("it runs");
    };
    run.id = u64::MAX;
    tokio::time::pause();
    let asked = Instant::now();
    home.supervisor.end_all().await;
    assert!(asked.elapsed() >= TO_END + GIVES_UP_AFTER);
    tokio::time::resume();
    home.until("it is gone", |_| !lives(&own)).await;
}

#[test]
fn an_approved_hook_is_there_before_anything_is_started() {
    let home = Home::new();
    let hook = json!({"event": "Stop", "command": "./run"});
    home.install("p", &json!({"requires": "*", "hooks": [hook]}), STAYS);
    let hooks = || Board::of(&home.source).hooks()[0].hooks.len();
    assert_eq!(hooks(), 0);
    home.approve();
    assert_eq!(hooks(), 1);
}

#[tokio::test]
async fn what_waits_is_said_again_only_when_it_changes() {
    let mut home = Home::new();
    home.install("p", &runs(), STAYS);
    let said = |home: &Home| home.supervisor.plugins["p"].asked_for.len();
    home.look();
    assert_eq!(said(&home), 1);
    home.approve();
    home.look();
    assert_eq!(said(&home), 0);
}

#[tokio::test]
async fn approving_again_from_another_shell_leaves_the_running_process() {
    let mut home = Home::new();
    let name = "a-program-on-one-path";
    home.install("p", &part(&json!({"command": name})), "");
    let approve_from = |home: &Home, bin: &str| {
        let bin = home.dir.path().join(bin);
        std::fs::create_dir_all(&bin).expect("a folder");
        write_program(&bin.join(name), STAYS);
        let plugin = home.source.read().installed.remove(0);
        let approved = home.source.approvals().approve(&plugin, Some(bin.into()));
        approved.expect("is kept");
    };
    approve_from(&home, "one");
    home.look();
    home.until("it runs", |home| home.starts() == 1).await;
    let token = home.token();
    approve_from(&home, "two");
    for _ in 0..3 {
        home.look();
    }
    assert_eq!(home.token(), token);
    assert_eq!(home.state(), PluginState::Running);

    let beside = home.dir.path().join("one/new");
    write_program(&beside, STAYS);
    std::fs::rename(beside, home.dir.path().join("one").join(name)).expect("replaces it");
    home.look();
    home.look();
    home.until("it runs again", |home| home.starts() == 2).await;
}
