//! `uniji agent outdated|upgrade` against a fake registry and a fake npm, offline.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use anyhow::anyhow;
use serde_json::{Value, json};
use uniji_cli::adapter::install::{Fetch, FetchError};
use uniji_cli::adapter::latest::NPM_REGISTRY_URL;
use uniji_cli::adapter::upgrade::{outdated, upgrade};
use uniji_cli::adapter::{AdapterContext, REGISTRY_URL};
use uniji_config::{Instance, UserConfig};
use uniji_daemon::probe::Answer;
use uniji_protocol::daemon::ReloadAgentsResponse;

use crate::adapter::{sha, tar_gz};

const ARCHIVE: &str = "https://example.com/claude-linux-x64.tar.gz";

struct Net {
    answers: HashMap<String, Vec<u8>>,
    asked: Mutex<Vec<String>>,
}

impl Fetch for Net {
    fn get(&self, url: &str) -> Result<Vec<u8>, FetchError> {
        self.asked.lock().expect("lock").push(url.to_string());
        self.answers
            .get(url)
            .cloned()
            .ok_or_else(|| FetchError(format!("{url}: no answer")))
    }
}

/// What the instance's daemon answers a reload with.
#[derive(Clone, Copy)]
enum Daemon {
    /// Changes every agent the file declares.
    Running,
    /// Changes none, as one started with `--agent` would.
    Overridden,
    Stopped,
    Refusing(&'static str),
}

struct Setup {
    dir: tempfile::TempDir,
    net: Net,
    checked: Mutex<Vec<String>>,
    daemon: Daemon,
    reloads: Mutex<usize>,
    /// What each command that starts answers as its version.
    answers: BTreeMap<String, Option<String>>,
    own: PathBuf,
}

impl Setup {
    fn new() -> Self {
        Self::under(tempfile::tempdir().expect("dir"))
    }

    fn under(dir: tempfile::TempDir) -> Self {
        let own = dir.path().join("bin/mine");
        std::fs::create_dir_all(own.parent().expect("parent")).expect("dir");
        std::fs::write(&own, "").expect("writes");
        Self {
            dir,
            net: Net {
                answers: HashMap::new(),
                asked: Mutex::new(Vec::new()),
            },
            checked: Mutex::new(Vec::new()),
            daemon: Daemon::Running,
            reloads: Mutex::new(0),
            answers: BTreeMap::new(),
            own,
        }
    }

    fn config(&self) -> PathBuf {
        self.dir.path().join("config.toml")
    }

    fn data(&self) -> PathBuf {
        self.dir.path().join("data")
    }

    fn write(&self, config: &str) {
        std::fs::write(self.config(), config).expect("writes");
    }

    fn written(&self) -> String {
        std::fs::read_to_string(self.config()).expect("reads")
    }

    fn npm(&mut self, package: &str, version: &str) {
        self.net.answers.insert(
            format!("{NPM_REGISTRY_URL}/{package}/latest"),
            json!({ "name": package, "version": version })
                .to_string()
                .into_bytes(),
        );
    }

    fn registry(&mut self, agents: &Value) {
        self.net.answers.insert(
            REGISTRY_URL.to_string(),
            json!({ "agents": agents }).to_string().into_bytes(),
        );
    }

    /// The registry's `claude-acp` at `version`, with `archive` as its Linux binary.
    fn binary(&mut self, version: &str, archive: &[u8], sha256: &str) {
        self.registry(&json!([{
            "id": "claude-acp", "name": "Claude", "version": version,
            "distribution": { "binary": { "linux-x86_64": {
                "archive": ARCHIVE, "cmd": "./claude-agent-acp", "sha256": sha256,
            }}},
        }]));
        self.net
            .answers
            .insert(ARCHIVE.to_string(), archive.to_vec());
    }

    fn installed(&self, version: &str) -> PathBuf {
        let path = self
            .data()
            .join("adapters/claude-acp")
            .join(version)
            .join("claude-agent-acp");
        std::fs::create_dir_all(path.parent().expect("parent")).expect("dir");
        std::fs::write(&path, "old").expect("writes");
        path
    }

    fn answers(&mut self, command: &str, version: &str) {
        self.answers
            .insert(command.to_string(), Some(version.to_string()));
    }

    fn with<T>(&self, run: impl FnOnce(&AdapterContext<'_>) -> T) -> T {
        let check = |command: &str| {
            self.checked.lock().expect("lock").push(command.to_string());
            match self.answers.get(command) {
                Some(version) => Ok(Answer {
                    agent: Some("Agent".to_string()),
                    version: version.clone(),
                    sign_in: Vec::new(),
                }),
                None => Err(anyhow!("the agent did not answer initialize")),
            }
        };
        let reload = || {
            *self.reloads.lock().expect("lock") += 1;
            match self.daemon {
                Daemon::Running => Ok(Some(ReloadAgentsResponse {
                    changed: UserConfig::load_from(&self.config())
                        .expect("loads")
                        .adapters
                        .into_keys()
                        .collect(),
                    ..ReloadAgentsResponse::default()
                })),
                Daemon::Overridden => Ok(Some(ReloadAgentsResponse::default())),
                Daemon::Stopped => Ok(None),
                Daemon::Refusing(message) => Err(anyhow!(message)),
            }
        };
        run(&AdapterContext {
            fetch: &self.net,
            config_path: &self.config(),
            instance: &Instance::at(self.data()),
            platform: &["linux-x86_64".to_string()],
            on_path: &|program| Some(PathBuf::from(program)),
            check: &check,
            reload: &reload,
            install_hooks: &|_| Ok(None),
        })
    }

    fn outdated(&self, json: bool) -> String {
        let config = UserConfig::load_from(&self.config()).expect("loads");
        let mut out = Vec::new();
        self.with(|ctx| outdated(&config, json, ctx, &mut out))
            .expect("lists");
        String::from_utf8(out).expect("utf-8")
    }

    fn rows(&self) -> BTreeMap<String, Value> {
        let printed: Value = serde_json::from_str(&self.outdated(true)).expect("one document");
        printed["agents"]
            .as_array()
            .expect("rows")
            .iter()
            .map(|row| (row["id"].as_str().expect("an id").to_string(), row.clone()))
            .collect()
    }

    fn upgrade(&self, ids: &[&str]) -> (String, Option<String>) {
        let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
        let mut out = Vec::new();
        let result = self.with(|ctx| upgrade(&ids, ctx, &mut out));
        (
            String::from_utf8(out).expect("utf-8"),
            result.err().map(|error| format!("{error:#}")),
        )
    }

    fn checked(&self) -> Vec<String> {
        self.checked.lock().expect("lock").clone()
    }

    fn reloads(&self) -> usize {
        *self.reloads.lock().expect("lock")
    }
}

fn every_kind() -> Setup {
    let mut setup = Setup::new();
    let binary = setup.installed("0.107.0").display().to_string();
    let own = setup.own.display().to_string();
    setup.write(&format!(
        "[sessions]\nagent = \"npx\"\n\n\
         [agents.npx]\ncommand = \"npx -y @a/b@1.0.0\"\n\n\
         [agents.uvx]\ncommand = \"uvx fast-acp==1.0.0\"\n\n\
         [agents.claude-acp]\ncommand = \"{binary}\"\n\n\
         [agents.mine]\ncommand = \"{own} acp\"\n"
    ));
    setup.npm("@a/b", "2.0.0");
    setup.registry(&json!([
        { "id": "claude-acp", "name": "Claude", "version": "0.108.0" },
        { "id": "fast", "name": "Fast", "version": "9.9.9",
          "distribution": { "uvx": { "package": "fast-acp==1.0.0" } } },
        { "id": "mine", "name": "Mine", "version": "3.1.0" },
    ]));
    setup.answers("npx -y @a/b@1.0.0", "1.0.0");
    setup.answers("uvx fast-acp==1.0.0", "1.0.0");
    setup.answers(&binary, "0.107.0");
    setup.answers(&format!("{own} acp"), "3.0.0");
    setup
}

#[test]
fn outdated_reads_installed_and_latest_for_every_kind_of_install() {
    let rows = every_kind().rows();
    let read = |id: &str| {
        let row = &rows[id];
        (
            row["install"].as_str(),
            row["installed"].as_str(),
            row["latest"].as_str(),
            row["outdated"].as_bool(),
        )
    };
    assert_eq!(
        read("npx"),
        (Some("npx"), Some("1.0.0"), Some("2.0.0"), Some(true))
    );
    assert_eq!(
        read("uvx"),
        (Some("uvx"), Some("1.0.0"), Some("1.0.0"), Some(false))
    );
    assert_eq!(
        read("claude-acp"),
        (Some("binary"), Some("0.107.0"), Some("0.108.0"), Some(true))
    );
    assert_eq!(
        read("mine"),
        (Some("own"), Some("3.0.0"), Some("3.1.0"), Some(true))
    );
    assert_eq!(rows["npx"]["package"], "@a/b");
    assert_eq!(rows["npx"]["upgrade"], "uniji agent upgrade npx");
    assert_eq!(rows["mine"]["upgrade"], Value::Null);
}

#[test]
fn the_text_carries_what_the_json_does() {
    let printed = every_kind().outdated(false);
    for line in [
        "npx\t1.0.0\t2.0.0\toutdated\tnpx\tuniji agent upgrade npx",
        "uvx\t1.0.0\t1.0.0\tcurrent\tuvx\tuniji agent upgrade uvx",
        "mine\t3.0.0\t3.1.0\toutdated\town\t-",
    ] {
        assert!(printed.lines().any(|found| found == line), "{printed}");
    }
}

#[test]
fn a_version_that_cannot_be_read_is_unknown_and_never_current() {
    let mut setup = every_kind();
    setup.answers.remove("npx -y @a/b@1.0.0");
    setup
        .answers
        .insert("uvx fast-acp==1.0.0".to_string(), None);
    setup.npm("@a/b", "1.0.0");
    let rows = setup.rows();
    for id in ["npx", "uvx"] {
        assert_eq!(rows[id]["installed"], Value::Null, "{id}");
        assert_eq!(rows[id]["outdated"], Value::Null, "{id}");
        assert_eq!(rows[id]["latest"], "1.0.0", "{id}");
        assert_ne!(rows[id]["notes"], json!([]), "{id}");
    }
    assert!(
        setup
            .outdated(false)
            .contains("npx\tunknown\t1.0.0\tunknown\t")
    );
}

#[test]
fn a_latest_that_cannot_be_read_is_unknown_and_leaves_the_other_rows() {
    let mut setup = every_kind();
    setup.net.answers.remove(REGISTRY_URL);
    let rows = setup.rows();
    assert_eq!(rows["npx"]["outdated"], true);
    for id in ["uvx", "claude-acp", "mine"] {
        assert_eq!(rows[id]["latest"], Value::Null, "{id}");
        assert_eq!(rows[id]["outdated"], Value::Null, "{id}");
    }
    let asked = setup.net.asked.lock().expect("lock");
    assert_eq!(asked.iter().filter(|url| *url == REGISTRY_URL).count(), 1);
}

#[test]
fn an_agent_that_answers_another_version_than_its_pin_is_read_by_the_pin() {
    let mut setup = every_kind();
    setup.answers("npx -y @a/b@1.0.0", "0.0.0");
    setup.npm("@a/b", "1.0.0");
    let row = &setup.rows()["npx"];
    assert_eq!(row["installed"], "0.0.0");
    assert_eq!(row["outdated"], false);
    assert_ne!(row["notes"], json!([]));
}

#[test]
fn upgrade_changes_only_the_pinned_version() {
    let mut setup = Setup::new();
    let config = "# was @a/b@1.0.0\n[sessions]\nagent = \"x\"\n\n\
        [agents.x]   # mine\nname = 'X'\n\
        command   = '/usr/bin/env X=1 npx -y @a/b@1.0.0 --flag' # @a/b@1.0.0\n\n\
        [agents.y]\ncommand = \"uvx fast==1.0.0\"\n[files]\nroots = []\n";
    setup.write(config);
    setup.npm("@a/b", "1.2.0");
    let command = "/usr/bin/env X=1 npx -y @a/b@1.2.0 --flag";
    setup.answers(command, "1.2.0");

    let (printed, error) = setup.upgrade(&["x"]);

    assert_eq!(error, None);
    assert_eq!(
        setup.written(),
        config.replace("@a/b@1.0.0 --flag", "@a/b@1.2.0 --flag")
    );
    assert_eq!(setup.checked(), [command]);
    assert!(printed.contains("x: 1.0.0 -> 1.2.0"), "{printed}");
    assert!(
        printed.contains("the running daemon starts the new version"),
        "{printed}"
    );
    assert!(!printed.contains("restart"), "{printed}");
    assert_eq!(setup.reloads(), 1);
}

fn pinned_upgrade(daemon: Daemon) -> (Setup, String, Option<String>) {
    let mut setup = Setup::new();
    setup.daemon = daemon;
    setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n");
    setup.npm("a", "2.0.0");
    setup.answers("npx a@2.0.0", "2.0.0");
    let (printed, error) = setup.upgrade(&[]);
    (setup, printed, error)
}

#[test]
fn with_no_daemon_running_the_upgrade_waits_for_its_start() {
    let (setup, printed, error) = pinned_upgrade(Daemon::Stopped);
    assert_eq!(error, None);
    assert!(
        printed.contains("the daemon reads it when it starts"),
        "{printed}"
    );
    assert_eq!(setup.reloads(), 1);
}

#[test]
fn a_daemon_that_refuses_the_reload_is_restarted_to_apply_it() {
    let (setup, _, error) = pinned_upgrade(Daemon::Refusing("config.toml does not parse"));
    let error = error.expect("fails");
    assert!(error.contains("config.toml does not parse"), "{error}");
    assert!(error.contains("restart the daemon to apply it"), "{error}");
    assert_eq!(setup.written(), "[agents.a]\ncommand = \"npx a@2.0.0\"\n");
}

#[test]
fn a_daemon_that_does_not_change_the_upgraded_agent_is_restarted_to_apply_it() {
    let (_, _, error) = pinned_upgrade(Daemon::Overridden);
    let error = error.expect("fails");
    assert!(error.contains("did not change a"), "{error}");
    assert!(error.contains("restart the daemon to apply it"), "{error}");
}

#[test]
fn a_refused_reload_still_names_the_agents_not_upgraded() {
    let mut setup = Setup::new();
    setup.daemon = Daemon::Refusing("config.toml does not parse");
    setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n[agents.b]\ncommand = \"npx b@1.0.0\"\n");
    setup.npm("a", "2.0.0");
    setup.npm("b", "2.0.0");
    setup.answers("npx a@2.0.0", "2.0.0");
    let error = setup.upgrade(&[]).1.expect("fails");
    assert!(error.contains("config.toml does not parse"), "{error}");
    assert!(error.contains("not upgraded: b"), "{error}");
}

#[test]
fn an_upgrade_that_writes_nothing_asks_no_reload() {
    let mut setup = Setup::new();
    setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n");
    setup.npm("a", "1.0.0");
    assert_eq!(setup.upgrade(&[]).1, None);
    assert_eq!(setup.reloads(), 0);
}

#[test]
fn upgrade_edits_an_inline_table_and_a_uvx_pin() {
    let mut setup = Setup::new();
    setup.write("agents = { y = { command = \"uvx fast==1.0.0\" } }\n");
    setup.registry(&json!([{ "id": "fast", "name": "Fast", "version": "1.1.0",
        "distribution": { "uvx": { "package": "fast@1.1.0" } } }]));
    setup.answers("uvx fast==1.1.0", "1.1.0");
    assert_eq!(setup.upgrade(&[]).1, None);
    assert_eq!(
        setup.written(),
        "agents = { y = { command = \"uvx fast==1.1.0\" } }\n"
    );
}

#[test]
fn upgrade_reads_a_registry_pin_that_has_extras() {
    let mut setup = Setup::new();
    setup.write("[agents.y]\ncommand = \"uvx --from fast[x]==1.0.0 fast-acp\"\n");
    setup.registry(&json!([{ "id": "fast", "name": "Fast", "version": "1.1.0",
        "distribution": { "uvx": { "package": "fast[x]==1.1.0" } } }]));
    setup.answers("uvx --from fast[x]==1.1.0 fast-acp", "1.1.0");
    assert_eq!(setup.upgrade(&[]).1, None);
    assert_eq!(
        setup.written(),
        "[agents.y]\ncommand = \"uvx --from fast[x]==1.1.0 fast-acp\"\n"
    );
}

#[test]
fn a_failed_check_does_not_print_the_command() {
    let mut setup = Setup::new();
    setup.write("[agents.a]\ncommand = \"/usr/bin/env KEY=hidden npx a@1.0.0\"\n");
    setup.npm("a", "2.0.0");
    let (printed, error) = setup.upgrade(&[]);
    assert!(printed.contains("2.0.0"), "{printed}");
    assert!(!printed.contains("hidden"), "{printed}");
    assert!(!error.expect("fails").contains("hidden"));
}

#[test]
fn the_upgrade_command_quotes_an_id_a_shell_would_split() {
    let mut setup = Setup::new();
    setup.write(
        "[sessions]\nagent = \"a b\"\n[agents.\"a b\"]\ncommand = \"npx a@1.0.0\"\n\
         [agents.-c]\ncommand = \"npx a@1.0.0\"\n",
    );
    setup.npm("a", "2.0.0");
    let rows = setup.rows();
    assert_eq!(rows["a b"]["upgrade"], "uniji agent upgrade 'a b'");
    assert_eq!(rows["-c"]["upgrade"], "uniji agent upgrade -- -c");
}

#[test]
fn a_failed_check_writes_nothing_and_the_other_adapters_still_upgrade() {
    let mut setup = Setup::new();
    setup.write(
        "[sessions]\nagent = \"a\"\n[agents.a]\ncommand = \"npx a@1.0.0\"\n\
         [agents.b]\ncommand = \"npx b@1.0.0\"\n",
    );
    setup.npm("a", "2.0.0");
    setup.npm("b", "2.0.0");
    setup.answers("npx b@2.0.0", "2.0.0");

    let (printed, error) = setup.upgrade(&[]);

    assert_eq!(error.as_deref(), Some("not upgraded: a"));
    assert!(printed.contains("did not answer initialize"), "{printed}");
    let written = setup.written();
    assert!(written.contains("npx a@1.0.0"), "{written}");
    assert!(written.contains("npx b@2.0.0"), "{written}");
}

#[test]
fn upgrade_never_moves_to_an_older_or_the_same_version() {
    for (latest, says) in [("1.0.0", "already at 1.0.0"), ("0.9.0", "newer")] {
        let mut setup = Setup::new();
        setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n");
        setup.npm("a", latest);
        let (printed, error) = setup.upgrade(&[]);
        assert_eq!(error, None);
        assert!(printed.contains(says), "{printed}");
        assert_eq!(setup.checked(), [] as [String; 0]);
        assert_eq!(setup.written(), "[agents.a]\ncommand = \"npx a@1.0.0\"\n");
    }
}

#[test]
fn a_latest_that_is_no_version_never_reaches_the_command() {
    let mut setup = Setup::new();
    setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n");
    setup.npm("a", "2.0.0 --registry=https://example.com");
    let (_, error) = setup.upgrade(&[]);
    assert_eq!(error.as_deref(), Some("not upgraded: a"));
    assert_eq!(setup.checked(), [] as [String; 0]);
}

#[test]
fn upgrade_unpacks_a_checked_binary_beside_the_old_one() {
    let mut setup = Setup::new();
    let archive = tar_gz(b"new");
    setup.binary("0.108.0", &archive, &sha(&archive));
    let old = setup.installed("0.107.0");
    let new = setup
        .data()
        .join("adapters/claude-acp/0.108.0/claude-agent-acp");
    let config = |path: &Path| {
        format!(
            "[agents.claude-acp]\ncommand = \"/usr/bin/env X=1 {} --flag\"\n",
            path.display()
        )
    };
    setup.write(&config(&old));
    setup.answers(
        &format!("/usr/bin/env X=1 {} --flag", new.display()),
        "0.108.0",
    );

    let (printed, error) = setup.upgrade(&["claude-acp"]);

    assert_eq!(error, None, "{printed}");
    assert_eq!(setup.written(), config(&new));
    assert_eq!(std::fs::read(&old).expect("the old one"), b"old");
    assert_eq!(std::fs::read(&new).expect("the new one"), b"new");
    assert!(printed.contains("0.107.0 -> 0.108.0"), "{printed}");
}

#[test]
fn a_binary_installed_under_a_quoted_path_upgrades_with_its_arguments() {
    let dir = tempfile::Builder::new()
        .prefix("O'Brien home ")
        .tempdir()
        .expect("dir");
    let mut setup = Setup::under(dir);
    let archive = tar_gz(b"new");
    setup.binary("0.108.0", &archive, &sha(&archive));
    let old = setup.installed("0.107.0").display().to_string();
    let new = setup
        .data()
        .join("adapters/claude-acp/0.108.0/claude-agent-acp")
        .display()
        .to_string();
    let command = |program: &str| shell_words::join([program, "", "a multiword value"]);
    let config = |program: &str| {
        let quoted = serde_json::to_string(&command(program)).expect("a TOML basic string");
        format!("[agents.claude-acp]\ncommand = {quoted}\n")
    };
    setup.write(&config(&old));
    setup.answers(&command(&new), "0.108.0");

    let (printed, error) = setup.upgrade(&["claude-acp"]);

    assert_eq!(error, None, "{printed}");
    let written = UserConfig::parse(&setup.written(), &setup.config()).expect("parses");
    assert_eq!(
        shell_words::split(&written.adapters["claude-acp"].command).expect("splits"),
        [new.as_str(), "", "a multiword value"]
    );
}

#[test]
fn a_binary_that_fails_its_checksum_or_has_none_changes_nothing() {
    let archive = tar_gz(b"new");
    for sha256 in ["0".repeat(64), String::new()] {
        let mut setup = Setup::new();
        setup.binary("0.108.0", &archive, &sha256);
        let old = setup.installed("0.107.0");
        let config = format!("[agents.claude-acp]\ncommand = \"{}\"\n", old.display());
        setup.write(&config);

        let (printed, error) = setup.upgrade(&[]);

        assert_eq!(error.as_deref(), Some("not upgraded: claude-acp"));
        assert!(printed.contains("sha256"), "{printed}");
        assert_eq!(setup.written(), config);
        assert_eq!(setup.checked(), [] as [String; 0]);
        assert!(old.exists());
        assert!(!setup.data().join("adapters/claude-acp/0.108.0").exists());
    }
}

#[test]
fn a_persons_own_program_is_named_and_not_touched() {
    let mut setup = Setup::new();
    let real = setup
        .dir
        .path()
        .join(".bun/install/global/node_modules/@a/b/dist/index.js");
    std::fs::create_dir_all(real.parent().expect("parent")).expect("dir");
    std::fs::write(&real, "").expect("writes");
    let link = setup.dir.path().join("bin/b");
    std::os::unix::fs::symlink(&real, &link).expect("links");
    let config = format!(
        "[sessions]\nagent = \"b\"\n[agents.b]\ncommand = \"/usr/bin/env X=1 {}\"\n\
         [agents.mine]\ncommand = \"{}\"\n",
        link.display(),
        setup.own.display()
    );
    setup.write(&config);
    setup.npm("@a/b", "2.0.0");
    setup.answers(&format!("/usr/bin/env X=1 {}", link.display()), "1.0.0");

    let (printed, error) = setup.upgrade(&[]);

    assert_eq!(error, None);
    assert!(printed.contains("bun add -g @a/b@latest"), "{printed}");
    assert!(
        printed.contains(&setup.own.display().to_string()),
        "{printed}"
    );
    assert_eq!(setup.written(), config);
    assert_eq!(setup.checked(), [] as [String; 0]);
    assert!(setup.net.asked.lock().expect("lock").is_empty());

    let row = &setup.rows()["b"];
    assert_eq!(row["package"], "@a/b");
    assert_eq!(row["latest"], "2.0.0");
    assert_eq!(row["outdated"], true);
    assert_eq!(row["upgrade"], "bun add -g @a/b@latest");
}

#[test]
fn an_unpinned_command_is_named_and_not_touched() {
    let mut setup = Setup::new();
    setup.write("[agents.a]\ncommand = \"npx -y a@latest\"\n");
    setup.npm("a", "2.0.0");
    let (printed, error) = setup.upgrade(&[]);
    assert_eq!(error, None);
    assert!(printed.contains("pins no version"), "{printed}");
    assert_eq!(setup.checked(), [] as [String; 0]);
}

#[test]
fn an_id_that_is_not_configured_stops_upgrade_before_any_fetch() {
    let mut setup = Setup::new();
    setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n");
    setup.npm("a", "2.0.0");
    let (_, error) = setup.upgrade(&["a", "nope"]);
    assert!(error.expect("refused").contains("nope"));
    assert!(setup.net.asked.lock().expect("lock").is_empty());
}

#[test]
fn a_file_changed_during_the_check_is_not_overwritten() {
    let mut setup = Setup::new();
    setup.write("[agents.a]\ncommand = \"npx a@1.0.0\"\n");
    setup.npm("a", "2.0.0");
    let changed = "[agents.a]\ncommand = \"npx a@1.5.0\"\n";
    let check = |_: &str| {
        setup.write(changed);
        Ok(Answer {
            agent: None,
            version: None,
            sign_in: Vec::new(),
        })
    };
    let mut out = Vec::new();
    let result = setup.with(|ctx| {
        upgrade(
            &[],
            &AdapterContext {
                check: &check,
                ..*ctx
            },
            &mut out,
        )
    });
    result.expect_err("refused");
    assert_eq!(setup.written(), changed);
}
