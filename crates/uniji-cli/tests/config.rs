//! `uniji config`: the path, the key reference and the check of a real file.

use uniji_cli::config;
use uniji_config::BackendKind;

const SERVED: &[BackendKind] = &[BackendKind::UNIJI, BackendKind::SSH];

fn printed(run: impl FnOnce(&mut Vec<u8>) -> anyhow::Result<()>) -> String {
    let mut out = Vec::new();
    run(&mut out).expect("prints");
    String::from_utf8(out).expect("utf-8")
}

#[test]
fn path_is_the_one_file_whether_or_not_it_exists() {
    let printed = printed(config::path);
    assert_eq!(
        printed.trim_end(),
        uniji_config::config_path()
            .expect("a home")
            .display()
            .to_string()
    );
}

#[test]
fn docs_name_every_key_with_its_meaning() {
    let printed = printed(|out| {
        config::docs(
            &[
                uniji_cli::ServerKind::uniji(),
                uniji_cli::ServerKind {
                    name: "dashboard",
                    keys: &[("username", "The dashboard login.")],
                    session_tools: None,
                    recognise: None,
                    present: None,
                    ..uniji_cli::ServerKind::ssh()
                },
                uniji_cli::ServerKind::ssh(),
            ],
            out,
        )
    });
    for key in uniji_config::config_keys::config_keys() {
        let leaf = key.name.rsplit('.').next().expect("a name");
        assert!(printed.contains(leaf), "{leaf} missing from\n{printed}");
        let first_line = key.doc.lines().next().expect("a doc");
        assert!(printed.contains(first_line), "{first_line} missing");
    }
    assert!(printed.contains("[agents.<id>]"), "{printed}");
    let (_, registered) = printed
        .split_once("[servers.<id>.dashboard]")
        .expect("the sub-table a kind registers");
    assert!(
        registered
            .lines()
            .any(|line| line == "  username  (string, optional, read by daemon, client)"),
        "{registered}"
    );
    assert!(
        printed.contains(
            "  roots  (array of strings, optional, default the daemon's working directory, read by daemon)"
        ),
        "{printed}"
    );
    assert!(printed.contains("[tools.<server>]"), "{printed}");
    assert!(!printed.contains("Experimental keys"), "{printed}");
    let (_, tunnel) = printed
        .split_once("[opentunnel]")
        .expect("the tunnel's table");
    assert!(tunnel.contains("  on  (boolean, optional"), "{printed}");
    assert!(tunnel.contains("  server  (string, optional"), "{printed}");
    let (_, claude) = printed
        .split_once("[agents.<id>.claude-agent-acp]")
        .expect("the claude-agent-acp sub-table");
    assert!(
        claude.contains(
            "  force-prompt-suggestions  (boolean, optional, default true, read by daemon)"
        ),
        "{printed}"
    );
    assert!(printed.contains("[servers.<id>.ssh]"), "{printed}");
    assert!(
        printed.contains("  agent  (string, optional, read by daemon, client)"),
        "{printed}"
    );
}

#[test]
fn check_of_a_file_with_the_old_names_says_what_each_is_now() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    std::fs::write(
        &path,
        "[sessions]\nbackend = \"desk\"\n[adapters.claude]\ncommand = \"c\"\n",
    )
    .expect("writes");
    let printed = printed(|out| {
        config::check(
            &path,
            &uniji_config::Instance::at(path.with_file_name("data")),
            SERVED,
            false,
            out,
        )
    });
    assert!(
        printed.contains("agents: none, no agent is configured: `[adapters]` is now `[agents]`"),
        "{printed}"
    );
    assert!(
        printed.contains("ignored, renamed key: adapters is now agents"),
        "{printed}"
    );
    assert!(
        printed.contains("ignored, renamed key: sessions.backend is now sessions.server"),
        "{printed}"
    );
}

#[test]
fn check_of_an_absent_file_says_no_adapter_is_configured() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    let printed = printed(|out| {
        config::check(
            &path,
            &uniji_config::Instance::at(path.with_file_name("data")),
            SERVED,
            false,
            out,
        )
    });
    assert!(
        printed.contains("absent, Uniji's defaults apply"),
        "{printed}"
    );
    assert!(
        printed.contains("agents: none, no agent is configured"),
        "{printed}"
    );
    assert!(printed.contains("uniji agent add"), "{printed}");
    assert!(printed.contains("files.roots: none declared"), "{printed}");
    assert!(!path.exists(), "check writes nothing");
}

#[test]
fn check_prints_the_merged_result_of_a_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let root = dir.path().join("work");
    std::fs::create_dir(&root).expect("root");
    let path = dir.path().join("config.toml");
    std::fs::write(
        &path,
        format!(
            "[sessions]\nagent = \"mine\"\ndirectories = [\"/srv/notes\"]\n\n[files]\nroots = [{root:?}]\n\n[agents.mine]\ncommand = \"my-own-acp\"\n\n[agents.yours]\ncommand = \"your-acp\"\n\n[listener]\naddress = \"8420\"\n"
        ),
    )
    .expect("writes");
    let printed = printed(|out| {
        config::check(
            &path,
            &uniji_config::Instance::at(path.with_file_name("data")),
            SERVED,
            false,
            out,
        )
    });
    assert!(printed.contains("(present)"), "{printed}");
    assert!(printed.contains("default agent: mine"), "{printed}");
    assert!(printed.contains("  mine: my-own-acp"), "{printed}");
    assert!(printed.contains("  yours: your-acp"), "{printed}");
    assert!(
        printed.contains("listener.address: 127.0.0.1:8420"),
        "{printed}"
    );
    assert!(
        printed.contains("sessions.directories:\n  /srv/notes\n"),
        "{printed}"
    );
    let canonical = std::fs::canonicalize(&root).expect("canonical");
    assert!(
        printed.contains(&format!("  {}", canonical.display())),
        "{printed}"
    );
}

#[test]
fn check_refuses_what_the_daemon_refuses() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    let refused = |source: &str| {
        std::fs::write(&path, source).expect("writes");
        let mut out = Vec::new();
        config::check(
            &path,
            &uniji_config::Instance::at(path.with_file_name("data")),
            SERVED,
            false,
            &mut out,
        )
        .expect_err("refused")
        .to_string()
    };
    assert!(refused("[sessions]\nagent = \"nowhere\"").contains("nowhere"));
    assert!(refused("[sessions]\nagent = 1").contains("not a valid Uniji configuration"));
    assert!(refused("[files]\nroots = [\"relative\"]").contains("absolute"));
    assert!(refused("[files]\nroots = [\"/definitely/not/there\"]").contains("cannot be used"));
    assert!(refused("[listener]\naddress = \"anywhere\"").contains("listener.address"));
    let ambiguous = refused("[agents.a]\ncommand = \"x\"\n[agents.b]\ncommand = \"y\"\n");
    assert!(ambiguous.contains("sessions.agent"), "{ambiguous}");
}

#[test]
fn check_lists_the_keys_it_ignores() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    std::fs::write(
        &path,
        "default = \"a\"\n\n[agents.a]\ncommand = \"c\"\ninstall = \"x\"\n",
    )
    .expect("writes");
    let mut out = Vec::new();
    config::check(
        &path,
        &uniji_config::Instance::at(path.with_file_name("data")),
        SERVED,
        false,
        &mut out,
    )
    .expect("accepted");
    let printed = String::from_utf8(out).expect("utf8");
    assert!(
        printed.contains("ignored, unknown key: agents.a.install"),
        "{printed}"
    );
    assert!(
        printed.contains("ignored, unknown key: default"),
        "{printed}"
    );
}

#[test]
fn bare_config_prints_each_key_off_its_default_with_its_origin() {
    let command_line = [
        uniji_config::layers::Setting::parse("listener.address=0.0.0.0:8420").expect("a key"),
        uniji_config::layers::Setting::parse("worktrees.exclude-from-backups=true").expect("a key"),
    ];
    let layered = uniji_config::layers::Layered::resolve(
        "[agents.mine]\ncommand = \"my-acp\"\n\n[listener]\naddress = \"8420\"\n",
        std::path::Path::new("/tmp/config.toml"),
        uniji_config::layers::Layers {
            command_line: &command_line,
            ..Default::default()
        },
    )
    .expect("resolves");
    assert_eq!(
        printed(|out| config::show(&layered, false, out)),
        "agents.mine.command = \"my-acp\"  # file\n\
         listener.address = \"0.0.0.0:8420\"  # --config\n\
         worktrees.exclude-from-backups = true  # --config\n"
    );
}

#[test]
fn bare_config_over_no_file_says_every_key_is_at_its_default() {
    let layered = uniji_config::layers::Layered::resolve(
        "",
        std::path::Path::new("/tmp/config.toml"),
        uniji_config::layers::Layers::default(),
    )
    .expect("resolves");
    assert_eq!(
        printed(|out| config::show(&layered, false, out)),
        "every key has its default value\n"
    );
}

fn layered_over(path: &std::path::Path, args: &[&str]) -> uniji_config::layers::Layered {
    let command_line: Vec<_> = args
        .iter()
        .map(|arg| uniji_config::layers::Setting::parse(arg).expect("a key"))
        .collect();
    let source = std::fs::read_to_string(path).unwrap_or_default();
    uniji_config::layers::Layered::resolve(
        &source,
        path,
        uniji_config::layers::Layers {
            command_line: &command_line,
            ..Default::default()
        },
    )
    .expect("resolves")
}

#[test]
fn check_validates_the_file_with_config_applied_over_it() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "[listener]\naddress = \"8420\"\n").expect("writes");
    let instance = uniji_config::Instance::at(path.with_file_name("data"));

    let printed = printed(|out| {
        config::check_layered(
            &path,
            &layered_over(&path, &["listener.address=0.0.0.0:9000"]),
            &instance,
            SERVED,
            false,
            out,
        )
    });
    assert!(
        printed.contains("listener.address: 0.0.0.0:9000"),
        "{printed}"
    );

    let refused = uniji_config::layers::Layered::resolve(
        "",
        &path,
        uniji_config::layers::Layers {
            command_line: &[
                uniji_config::layers::Setting::parse(r#"files.roots=["relative"]"#).expect("a key"),
            ],
            ..Default::default()
        },
    )
    .expect_err("an override the daemon would refuse");
    assert!(refused.to_string().contains("--config"), "{refused}");
}

#[test]
fn check_with_no_override_still_names_the_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    std::fs::write(&path, "[files]\nroots = [\"relative\"]\n").expect("writes");
    let refused = config::check(
        &path,
        &uniji_config::Instance::at(path.with_file_name("data")),
        SERVED,
        false,
        &mut Vec::new(),
    )
    .expect_err("refused")
    .to_string();
    assert!(refused.contains(&path.display().to_string()), "{refused}");
    assert!(!refused.contains("--config"), "{refused}");
}

#[test]
fn config_list_as_json_names_each_key_its_value_and_origin() {
    let layered = uniji_config::layers::Layered::resolve(
        "[agents.mine]\ncommand = \"my-acp\"\n",
        std::path::Path::new("/tmp/config.toml"),
        uniji_config::layers::Layers::default(),
    )
    .expect("resolves");
    let printed: serde_json::Value =
        serde_json::from_str(&printed(|out| config::show(&layered, true, out))).expect("json");
    assert_eq!(
        printed,
        serde_json::json!({"keys": [
            {"key": "agents.mine.command", "value": "\"my-acp\"", "origin": "file"},
        ]})
    );
}

fn check_json(source: &str) -> (std::path::PathBuf, serde_json::Value) {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    std::fs::write(&path, source).expect("writes");
    let printed = printed(|out| {
        config::check(
            &path,
            &uniji_config::Instance::at(path.with_file_name("data")),
            SERVED,
            true,
            out,
        )
    });
    (path, serde_json::from_str(&printed).expect("json"))
}

#[test]
fn config_check_as_json_prints_the_file_as_its_own_tree() {
    let (path, printed) = check_json(
        "[agents.mine]\ncommand = \"my-acp\"\n[listener]\naddress = \"8420\"\n[bogus]\nx = 1\n",
    );
    assert_eq!(printed["file"], path.display().to_string());
    assert_eq!(printed["present"], true);
    assert_eq!(printed["sessions"]["agent"], serde_json::Value::Null);
    assert_eq!(printed["agents"]["mine"]["command"], "my-acp");
    assert_eq!(printed["files"]["roots"], serde_json::json!([]));
    assert_eq!(printed["worktrees"]["exclude-from-backups"], false);
    assert_eq!(printed["listener"]["address"], "8420");
    assert_eq!(printed["redaction"]["agent-stderr"], true);
    assert_eq!(printed["terminal"]["glyphs"], "auto");
    assert_eq!(printed["servers"], serde_json::json!({}));
    assert_eq!(printed["unknownKeys"], serde_json::json!(["bogus"]));
    assert!(printed.get("bogus").is_none(), "{printed}");
}

#[test]
fn config_check_as_json_carries_a_server_s_own_kind_table() {
    let (_, printed) = check_json(
        "[servers.dash]\nkind = \"dashboard\"\naddress = \"dash\"\n[servers.dash.dashboard]\nusername = \"operator\"\n[servers.dash.other]\nx = 1\n",
    );
    assert_eq!(
        printed["servers"]["dash"]["dashboard"],
        serde_json::json!({"username": "operator"})
    );
    assert!(
        printed["servers"]["dash"].get("other").is_none(),
        "{printed}"
    );
    assert_eq!(
        printed["unknownKeys"],
        serde_json::json!(["servers.dash.other"])
    );
}

#[test]
fn config_check_as_json_carries_every_key_the_file_accepts() {
    let (_, printed) = check_json(
        "[agents.a]\ncommand = \"a-acp\"\n[servers.b]\nkind = \"ssh\"\naddress = \"b\"\n[servers.b.ssh]\n[tools.t]\n",
    );
    // A plugin's settings are left out: one a plugin calls sensitive may stand there as text.
    let is_left_out = |name: &str| name.starts_with("plugins.<folder>");
    let keys = uniji_config::config_keys::config_keys();
    for key in keys.into_iter().filter(|key| !is_left_out(&key.name)) {
        let pointer: String = key
            .name
            .split('.')
            .map(|segment| match segment {
                segment if segment.starts_with('<') => "/*".to_string(),
                segment => format!("/{segment}"),
            })
            .collect();
        let mut nodes = vec![&printed];
        for segment in pointer.split('/').skip(1) {
            nodes = nodes
                .into_iter()
                .flat_map(|node| match segment {
                    "*" => node
                        .as_object()
                        .into_iter()
                        .flat_map(|map| map.values())
                        .collect(),
                    segment => node.get(segment).into_iter().collect::<Vec<_>>(),
                })
                .collect();
        }
        assert!(!nodes.is_empty(), "{} missing from {printed}", key.name);
    }
}

#[test]
fn check_names_a_server_whose_kind_this_build_does_not_connect_to() {
    let source = "[servers.desk]\nkind = \"dashbord\"\naddress = \"desk\"\n[servers.box]\nkind = \"ssh\"\naddress = \"box\"\n";
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("config.toml");
    std::fs::write(&path, source).expect("writes");
    let printed = printed(|out| {
        config::check(
            &path,
            &uniji_config::Instance::at(path.with_file_name("data")),
            SERVED,
            false,
            out,
        )
    });
    assert!(
        printed.contains(
            "skipped, servers.desk: this uniji connects to uniji and ssh servers only, not dashbord"
        ),
        "{printed}"
    );
    assert!(!printed.contains("servers.box"), "{printed}");
    let (_, json) = check_json(source);
    assert_eq!(json["unservedServers"], serde_json::json!(["desk"]));
}

#[test]
fn config_list_names_a_plugins_settings_and_shows_no_value() {
    let layered = uniji_config::layers::Layered::resolve(
        "[plugins.notes.settings]\ntoken = \"plain\"\n[plugins.shop]\nsettings = \"plain\"\n",
        std::path::Path::new("/tmp/config.toml"),
        uniji_config::layers::Layers::default(),
    )
    .expect("resolves");
    for json in [false, true] {
        let printed = printed(|out| config::show(&layered, json, out));
        assert!(printed.contains("plugins.notes.settings"), "{printed}");
        assert!(printed.contains("token"), "{printed}");
        assert!(!printed.contains("plain"), "{printed}");
    }
}
