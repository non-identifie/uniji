//! A daemon of the released binary and the plugins of the person's folder.

#![allow(clippy::expect_used)]

use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt as _;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use rustix::process::{Pid, Signal, kill_process, test_kill_process};
use serde_json::{Value, json};
use uniji_protocol::daemon::{Profile, initialize_as};
use uniji_protocol::initialize::Implementation;

/// An agent that answers what a session needs, and nothing else.
const AGENT: &str = r#"while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -E 's/^[^{]*[{][^{]*"id":("[^"]*"|[0-9]+).*/\1/')
  case "$line" in
    *'"method":"initialize"'*) result='{"protocolVersion":1}' ;;
    *'"method":"session/new"'*) result='{"sessionId":"0c1f"}' ;;
    *'"method":"session/prompt"'*) result='{"stopReason":"end_turn"}' ;;
    *) continue ;;
  esac
  printf '{"jsonrpc":"2.0","id":%s,"result":%s}\n' "$id" "$result"
done
"#;

/// Joins the daemon with its token, then sends what the test leaves it to publish.
const PLUGIN: &str = r#"#!/bin/sh
{
  sed "s/TOKEN/$UNIJI_PLUGIN_TOKEN/" initialize
  until [ -f publish ]; do sleep 0.05; done
  cat publish
  exec sleep 600
} | "$(cat uniji)" connect > heard
"#;

struct Home {
    dir: tempfile::TempDir,
    daemon: Option<Child>,
}

impl Drop for Home {
    fn drop(&mut self) {
        if let Some(daemon) = &mut self.daemon {
            crate::support::stop(daemon);
        }
    }
}

impl Home {
    fn new() -> Self {
        let dir = tempfile::tempdir().expect("a home");
        Self { dir, daemon: None }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn write(&self, name: &str, text: &str) {
        let path = self.path(name);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("a folder");
        // Moved into place, so nothing reads half of it.
        let staged = path.with_extension("staged");
        std::fs::write(&staged, text).expect("writes");
        std::fs::set_permissions(&staged, Permissions::from_mode(0o755)).expect("sets");
        std::fs::rename(staged, path).expect("moves");
    }

    fn read(&self, name: &str) -> Option<String> {
        std::fs::read_to_string(self.path(name)).ok()
    }

    /// The plugin `keeper`, whose `app.uniji` part is `part`.
    fn declare(&self, part: &Value) {
        let manifest = json!({
            "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
            "name": "keeper",
            "extensions": {"app.uniji": part},
        });
        let path = ".agents/plugins/keeper/plugin.json";
        self.write(path, &manifest.to_string());
    }

    fn uniji(&self, args: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_uniji"));
        for (name, _) in std::env::vars_os() {
            if name.to_string_lossy().starts_with("UNIJI_") {
                command.env_remove(name);
            }
        }
        command
            .env("HOME", self.dir.path())
            .env("XDG_CONFIG_HOME", self.path(".config"))
            .args(args);
        command
    }

    fn printed(&self, args: &[&str]) -> String {
        let ran = self.uniji(args).output().expect("runs");
        assert!(ran.status.success(), "{args:?}: {ran:?}");
        String::from_utf8(ran.stdout).expect("UTF-8")
    }

    fn json(&self, args: &[&str]) -> Value {
        serde_json::from_str(&self.printed(args)).expect("JSON")
    }

    fn start_daemon(&mut self) -> Pid {
        let log = std::fs::File::create(self.path("log")).expect("a log");
        let daemon = self
            .uniji(&["daemon"])
            .stdout(Stdio::null())
            .stderr(log)
            .spawn()
            .expect("starts");
        let pid = Pid::from_child(&daemon);
        self.daemon = Some(daemon);
        let socket = self.path(".uniji/uniji.sock");
        until("the daemon listens", || {
            std::os::unix::net::UnixStream::connect(&socket).ok()
        });
        pid
    }
}

/// The commands `daemon` runs, but for `openusage`, which it reads wherever that is installed.
fn children(daemon: Pid) -> Vec<String> {
    let listed = Command::new("ps")
        .args(["-ax", "-o", "ppid=,command="])
        .output();
    let listed = String::from_utf8_lossy(&listed.expect("runs").stdout).into_owned();
    assert!(!listed.is_empty(), "ps lists nothing");
    let parent = daemon.as_raw_nonzero().to_string();
    let its = listed
        .lines()
        .filter_map(|line| line.trim_start().split_once(' '));
    its.filter(|(of, command)| *of == parent && !command.to_lowercase().contains("openusage"))
        .map(|(_, command)| command.to_string())
        .collect()
}

fn until<T>(what: &str, mut holds: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(60);
    while Instant::now() < deadline {
        if let Some(found) = holds() {
            return found;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("never: {what}");
}

#[test]
fn an_approved_plugin_runs_its_process_and_its_hook_and_shows_its_item() {
    let mut home = Home::new();
    home.write("agent.sh", AGENT);
    let command = Value::from(format!("sh {}", home.path("agent.sh").display()));
    let config = format!("[agents.stub]\ncommand = {command}\n");
    home.write(".config/uniji/config.toml", &config);
    home.declare(&json!({
        "requires": "*",
        "process": {"command": "./run"},
        "hooks": [{"event": "UserPromptSubmit", "command": "./hook"}],
    }));
    let who = Implementation::new("keeper", "0.0.0");
    let mut joins = serde_json::to_value(initialize_as(who, Profile::Trusted)).expect("encodes");
    joins["_meta"]["sh.uniji/initialize"][uniji_plugins::TOKEN_MEMBER] = "TOKEN".into();
    let call = |id: u64, method: &str, params: &Value| {
        format!(
            "{}\n",
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
        )
    };
    let folder = |name: &str| format!(".agents/plugins/keeper/{name}");
    home.write(&folder("initialize"), &call(1, "initialize", &joins));
    home.write(&folder("uniji"), env!("CARGO_BIN_EXE_uniji"));
    home.write(&folder("run"), PLUGIN);
    home.write(
        &folder("hook"),
        "#!/bin/sh\ncat > hooking && mv hooking hooked\n",
    );
    home.printed(&["plugin", "approve", "keeper", "--yes"]);
    home.start_daemon();

    let cwd = home.dir.path().to_string_lossy().into_owned();
    home.printed(&["session", "start", "--cwd", &cwd, "--prompt", "go"]);
    let hooked = until("the hook runs", || home.read(&folder("hooked")));
    let hooked: Value = serde_json::from_str(&hooked).expect("JSON");
    assert_eq!(hooked["prompt"], "go", "{hooked}");
    let session = hooked["session_id"].as_str().expect("a session");

    let items = json!([{
        "session_id": session, "id": "a", "kind": "task", "name": "Task", "label": "shop #41",
        "url": "https://example.com/41",
        "state": {"word": "open", "mark": "ready", "urgency": "ready", "changed_at": 1},
        "read_at": 1, "holds_for": 600_000,
    }]);
    let publishes = json!({"plugin": "keeper", "items": items});
    home.write(&folder("publish"), &call(2, "publish_items", &publishes));
    let shown = until("the item is on the row", || {
        let row = home.json(&["session", "show", session, "--json"]);
        let shown = row.to_string();
        shown.contains("shop #41").then_some(shown)
    });
    assert!(shown.contains("https://example.com/41"), "{shown}");

    let listed = home.json(&["plugin", "list", "--json"]);
    assert_eq!(listed["fromDaemon"], true, "{listed}");
    assert_eq!(listed["plugins"][0]["state"], "running", "{listed}");
}

#[test]
fn with_no_plugin_the_daemon_starts_nothing_and_says_nothing_of_it() {
    for is_unreadable in [false, true] {
        let mut home = Home::new();
        let folder = home.path(".agents/plugins");
        if is_unreadable {
            std::fs::create_dir_all(&folder).expect("a folder");
            std::fs::set_permissions(&folder, Permissions::from_mode(0o000)).expect("sets");
        }
        let daemon = home.start_daemon();

        let listed = home.json(&["plugin", "list", "--json"]);
        assert_eq!(listed["fromDaemon"], true, "{listed}");
        assert_eq!(listed["plugins"], json!([]), "{listed}");
        let started = children(daemon);
        assert!(started.is_empty(), "{started:?}");
        let log = home.read("log").expect("a log");
        assert!(!log.contains("uniji_plugins"), "{log}");
        // The hook runner says once that it cannot read the folder.
        let said = log.to_lowercase().matches("agent plugin").count();
        assert!(said <= usize::from(is_unreadable), "{log}");
        std::fs::set_permissions(&folder, Permissions::from_mode(0o755)).ok();
    }
}

#[test]
fn an_interrupted_daemon_ends_its_plugins_processes_before_it_exits() {
    let mut home = Home::new();
    home.declare(&json!({"requires": "*", "process": {"command": "./run"}}));
    let script = "#!/bin/sh\necho $$ > starting\nmv starting started\nexec sleep 600\n";
    home.write(".agents/plugins/keeper/run", script);
    home.printed(&["plugin", "approve", "keeper", "--yes"]);

    let daemon = home.start_daemon();
    let pid = until("the process starts", || {
        let id = home.read(".agents/plugins/keeper/started")?;
        Pid::from_raw(id.trim().parse().ok()?)
    });
    kill_process(daemon, Signal::INT).expect("signals");
    until("the daemon exits", || {
        home.daemon.as_mut()?.try_wait().ok()?
    });
    assert!(test_kill_process(pid).is_err(), "the process is gone");
}
