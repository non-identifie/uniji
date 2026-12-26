use super::*;
use serde_json::json;

/// A home whose variables are only those given.
struct Fixture {
    dir: tempfile::TempDir,
    program: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        use std::os::unix::fs::PermissionsExt as _;
        let dir = tempfile::tempdir().expect("a home");
        let program = dir.path().join("uniji");
        std::fs::write(&program, "#!/bin/sh\necho uniji 0.0.1\n").expect("writes");
        std::fs::set_permissions(&program, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        Self { dir, program }
    }

    fn installed(agent: Agent) -> Self {
        let home = Self::new();
        home.install(agent, &|_| None);
        home
    }

    fn install(&self, agent: Agent, var: &dyn Fn(&str) -> Option<String>) {
        let machine = Machine {
            home: self.dir.path(),
            var,
            uniji: &self.program,
            declared: &|_| Some(fake_codex()),
        };
        agent.install(&machine).expect("installs");
    }

    fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    fn write(&self, name: &str, text: &str) {
        let path = self.path(name);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("creates");
        std::fs::write(path, text).expect("writes");
    }

    fn shims(&self, set: &[(&str, &str)]) -> Shims {
        let set: HashMap<String, String> = set
            .iter()
            .map(|(name, value)| ((*name).to_string(), (*value).to_string()))
            .collect();
        Shims::new(
            self.dir.path().to_path_buf(),
            Box::new(move |name| set.get(name).cloned()),
        )
    }

    fn standing(&self, adapter: &str, command: &str, options: &Value) -> Standing {
        let meta = json!({"claudeCode": {"options": options}});
        self.shims(&[]).standing(
            &Starting {
                adapter,
                command,
                cwd: Some(&self.path("project")),
                meta: meta.as_object(),
            },
            true,
        )
    }

    fn runs(&self) -> Standing {
        Standing::Runs(self.program.clone())
    }
}

fn fake_codex() -> String {
    let fake = concat!(env!("CARGO_MANIFEST_DIR"), "/src/shim/fake-codex.sh");
    format!("sh {}", shell_words::quote(fake))
}

fn why(standing: Standing) -> String {
    match standing {
        Standing::Skipped(why) => why,
        other => panic!("it runs the hook: {other:?}"),
    }
}

#[test]
fn an_agent_runs_the_hook_once_it_is_installed() {
    for (agent, id, command) in [
        (Agent::Claude, "claude-acp", "claude-agent-acp".to_string()),
        (Agent::Codex, "codex-acp", fake_codex()),
        (
            Agent::OpenCode,
            "mine",
            "env A=1 /opt/bin/opencode acp".into(),
        ),
        (Agent::Hermes, "mine", "hermes acp".to_string()),
    ] {
        let missing = why(Fixture::new().standing(id, &command, &Value::Null));
        let install = format!("Run `uniji hooks install {}`", agent.name());
        assert!(missing.ends_with(&install), "{missing}");

        let home = Fixture::installed(agent);
        assert_eq!(home.standing(id, &command, &Value::Null), home.runs());
    }
}

#[test]
fn an_agent_under_another_name_is_known_by_what_its_command_runs() {
    for (command, agent) in [
        ("npx -y opencode-ai@2.5.1 acp", Some(Agent::OpenCode)),
        ("bun x opencode-ai acp", Some(Agent::OpenCode)),
        ("uv run hermes acp", Some(Agent::Hermes)),
        (
            "uvx --from hermes-agent[acp] hermes acp",
            Some(Agent::Hermes),
        ),
        (
            "env -i HOME=/x npx -y claude-agent-acp@0.119.0",
            Some(Agent::Claude),
        ),
        ("npx -y grok --agent claude", None),
        ("npx", None),
    ] {
        assert_eq!(Agent::of_adapter("work", Some(command)), agent, "{command}");
    }
}

#[test]
fn a_hooks_program_is_looked_for_where_the_agents_shell_would() {
    let home = Fixture::new();
    let bin = home.dir.path().to_str().expect("UTF-8");
    assert!(is_there("uniji", Some(bin)));
    assert!(!is_there("uniji-gone", Some(bin)));
    assert!(!is_there("/gone/uniji", Some(bin)));
    for unseen in ["$HOME/uniji", "~/uniji", "./uniji"] {
        assert!(is_there(unseen, Some(bin)), "{unseen}");
    }
    assert!(is_there("uniji", None));
}

#[tokio::test]
async fn an_agent_uniji_has_no_hook_for_is_warned_of_by_what_is_declared() {
    let home = Fixture::new();
    let warned = async |hooks: &str| {
        let hooks = uniji_config::UserConfig::parse(hooks, Path::new("config.toml"));
        let (state, _events) = crate::testing::harness_shimmed(
            home.path("sessions"),
            Vec::new(),
            hooks.expect("the file is accepted").hooks,
            home.shims(&[]),
            crate::session_meta::SessionMeta::default(),
        );
        warning(&state, "grok".into(), "grok agent stdio".into()).await
    };
    let on = |event: &str| format!("[[hooks]]\nevent = \"{event}\"\ncommand = \"true\"\n");
    assert_eq!(warned("").await, None);
    assert_eq!(warned(&on("Stop")).await, None);
    let observed = warned(&on("PostToolUse")).await.expect("a warning");
    assert!(observed.contains("its calls run none"), "{observed}");
    assert!(!observed.contains("refused"), "{observed}");
    let guarded = warned(&on("PreToolUse")).await.expect("a warning");
    assert!(guarded.contains("its sessions are refused"), "{guarded}");
}

#[test]
fn a_directory_the_command_or_the_session_names_is_the_one_read() {
    let home = Fixture::installed(Agent::Claude);
    let other = home.path("other");
    let named = format!("CLAUDE_CONFIG_DIR={}", other.display());
    let command = format!("env -u B {named} claude-agent-acp");
    let options = json!({"env": {"CLAUDE_CONFIG_DIR": other}});

    let by_command = why(home.standing("claude", &command, &Value::Null));
    assert!(
        by_command.ends_with(&format!("Run `{named} uniji hooks install claude`")),
        "{by_command}"
    );
    let by_session = why(home.standing("claude", "claude-agent-acp", &options));
    assert_eq!(by_session, by_command);
    let by_home = format!("env -i HOME={} claude-agent-acp", other.display());
    why(home.standing("claude", &by_home, &Value::Null));

    home.install(Agent::Claude, &|name| {
        (name == "CLAUDE_CONFIG_DIR").then(|| other.to_string_lossy().into_owned())
    });
    assert_eq!(home.standing("claude", &command, &Value::Null), home.runs());
}

#[test]
fn claude_skips_the_hook_under_these_session_options() {
    let home = Fixture::installed(Agent::Claude);
    let standing = |options: Value| home.standing("claude", "claude-agent-acp", &options);
    for (options, named) in [
        (json!({"settingSources": ["project"]}), "leave `user` out"),
        (
            json!({"extraArgs": {"setting-sources": "project,local"}}),
            "leave `user` out",
        ),
        (json!({"extraArgs": {"bare": null}}), "`bare`"),
        (
            json!({"env": {"CLAUDE_CODE_SAFE_MODE": "1"}}),
            "`CLAUDE_CODE_SAFE_MODE`",
        ),
        (
            json!({"settings": {"disableAllHooks": true}}),
            "`disableAllHooks`",
        ),
        (
            json!({"settings": "{\"disableAllHooks\": true}"}),
            "`disableAllHooks`",
        ),
    ] {
        let why = why(standing(options));
        assert!(why.contains(named), "{why}");
        assert!(why.contains("uniji hooks install claude"), "{why}");
    }
    assert_eq!(
        standing(json!({"settingSources": ["user"], "extraArgs": {"bare": false}})),
        home.runs()
    );
}

#[test]
fn claude_takes_disable_all_hooks_from_the_nearest_settings_that_say() {
    let home = Fixture::installed(Agent::Claude);
    let standing = |options: Value| home.standing("claude", "claude-agent-acp", &options);
    home.write(
        "project/.claude/settings.json",
        r#"{"disableAllHooks": true}"#,
    );
    assert!(why(standing(Value::Null)).contains("project/.claude/settings.json"));
    assert_eq!(standing(json!({"settingSources": ["user"]})), home.runs());
    home.write(
        "project/.claude/settings.local.json",
        r#"{"disableAllHooks": false}"#,
    );
    assert_eq!(standing(Value::Null), home.runs());
}

#[test]
fn codex_skips_the_hook_where_its_hooks_are_off_or_untrusted() {
    let home = Fixture::installed(Agent::Codex);
    let codex = fake_codex();
    home.write("project/.git", "");
    home.write("project/.codex/config.toml", "[features]\nhooks = false\n");
    let by_project = why(home.standing("codex", &codex, &Value::Null));
    assert!(
        by_project.contains("project/.codex/config.toml"),
        "{by_project}"
    );
    let given = r#"env 'CODEX_CONFIG={"features":{"hooks":true}}'"#;
    let command = format!("{given} {codex}");
    // `env` stands before the fake here, so nothing answers as Codex but the declared command.
    assert_eq!(home.standing("codex", &command, &Value::Null), home.runs());
    let trust = std::fs::read_to_string(home.path(".codex/config.toml")).expect("reads");
    let project = std::fs::canonicalize(home.path("project")).expect("a project");
    let marked = format!(
        "# {trust}\n[projects.{}]\ntrust_level = \"untrusted\"\n",
        json!(project)
    );
    home.write(".codex/config.toml", &marked);
    assert_eq!(home.standing("codex", &codex, &Value::Null), home.runs());
    home.write(".codex/config.toml", &trust);
    std::fs::remove_dir_all(home.path("project")).expect("removes");

    home.write(".codex/config.toml", "");
    let untrusted = why(home.standing("codex", &codex, &Value::Null));
    assert!(untrusted.contains("does not trust"), "{untrusted}");
    let unasked = "env OPENAI_API_KEY=s3cret /nowhere/codex-acp";
    let unasked = why(home.standing("codex", unasked, &Value::Null));
    assert!(!unasked.contains("s3cret"), "{unasked}");
}

#[test]
fn codex_is_asked_for_its_trust_again_only_once_its_files_change() {
    let home = Fixture::installed(Agent::Codex);
    let shims = home.shims(&[]);
    let asked = |command: &str| {
        shims.standing(
            &Starting {
                adapter: "codex",
                command,
                cwd: None,
                meta: None,
            },
            true,
        )
    };
    assert_eq!(asked(&fake_codex()), home.runs());
    assert_eq!(asked("/nowhere/codex-acp"), home.runs());
    home.write(".codex/config.toml", "");
    why(asked("/nowhere/codex-acp"));
}

#[test]
fn hermes_reads_the_profile_its_command_or_its_home_names() {
    let home = Fixture::installed(Agent::Hermes);
    let standing = |command: &str| home.standing("hermes", command, &Value::Null);
    let work = home.path(".hermes/profiles/work");
    let install = format!("HERMES_HOME={} uniji hooks install hermes", work.display());
    assert!(why(standing("hermes -p Work acp")).contains(&install));
    home.write(".hermes/active_profile", "work\n");
    assert!(why(standing("hermes acp")).contains(&install));
    assert_eq!(standing("hermes --profile=default acp"), home.runs());
    assert!(why(standing("env HERMES_SAFE_MODE=1 hermes -p default acp")).contains("SAFE_MODE"));

    std::fs::remove_file(home.path(".hermes/active_profile")).expect("removes");
    home.write(".hermes/shell-hooks-allowlist.json", "{}");
    assert!(why(standing("hermes acp")).contains("does not approve"));
}

#[test]
fn hermes_that_approves_any_hook_needs_no_approval_of_ours() {
    let home = Fixture::installed(Agent::Hermes);
    home.write(".hermes/shell-hooks-allowlist.json", "{}");
    let standing = |command: &str| home.standing("hermes", command, &Value::Null);
    assert_eq!(
        standing("env HERMES_ACCEPT_HOOKS=1 hermes acp"),
        Standing::Outdated
    );
    assert_eq!(standing("hermes --accept-hooks acp"), Standing::Outdated);
    let config = std::fs::read_to_string(home.path(".hermes/config.yaml")).expect("reads");
    home.write(
        ".hermes/config.yaml",
        &format!("hooks_auto_accept: true\n{config}"),
    );
    assert_eq!(standing("hermes acp"), Standing::Outdated);
}

#[test]
fn a_hook_an_install_would_write_otherwise_still_runs() {
    let home = Fixture::installed(Agent::Hermes);
    for name in [".hermes/config.yaml", ".hermes/shell-hooks-allowlist.json"] {
        let text = std::fs::read_to_string(home.path(name)).expect("reads");
        let edited = text.replace(" hook p", " --instance dev hook p");
        assert_ne!(edited, text);
        home.write(name, &edited);
    }
    assert_eq!(
        home.standing("hermes", "hermes acp", &Value::Null),
        Standing::Outdated
    );

    let home = Fixture::installed(Agent::Codex);
    let hooks = std::fs::read_to_string(home.path(".codex/hooks.json")).expect("reads");
    let mut hooks: Value = serde_json::from_str(&hooks).expect("JSON");
    hooks["hooks"]["SessionStart"] = json!([]);
    home.write(".codex/hooks.json", &format!("{hooks:#}"));
    assert_eq!(
        home.standing("codex", &fake_codex(), &Value::Null),
        Standing::Outdated
    );
}

#[test]
fn opencode_drops_the_plugin_its_configuration_takes_out() {
    let home = Fixture::installed(Agent::OpenCode);
    let standing = |command: &str| home.standing("opencode", command, &Value::Null);
    home.write(
        ".config/opencode/opencode.jsonc",
        "{\n  // \"none\" of them\n  \"$schema\": \"https://x/y\", /* , */\n  \"plugins\": [\"-*\", ],\n}",
    );
    let off = why(standing("opencode acp"));
    assert!(off.contains("opencode.jsonc turns the plugin"), "{off}");
    home.write("project/opencode.json", r#"{"plugins": ["uniji"]}"#);
    assert_eq!(standing("opencode acp"), home.runs());
    home.write(
        "project/.opencode/opencode.json",
        r#"{"plugins": ["-uniji"]}"#,
    );
    assert!(why(standing("opencode acp")).contains("project/.opencode"));
    home.write("project/.opencode/opencode.json", "{}");
    assert_eq!(standing("opencode acp"), home.runs());
    let plugin = ".config/opencode/plugins/uniji.js";
    let text = std::fs::read_to_string(home.path(plugin)).expect("reads");
    let cut = text
        .find(r#"await ctx.tool.hook("execute.after""#)
        .expect("registers");
    home.write(plugin, &text[..cut]);
    let cut_off = why(standing("opencode acp"));
    assert!(
        cut_off.contains("has no hook of Uniji's on every tool call"),
        "{cut_off}"
    );
    home.write(plugin, &text);
    let given = r#"env 'OPENCODE_CONFIG_CONTENT={"plugins":["*"]}' opencode acp"#;
    assert_eq!(standing(given), home.runs());
}

#[test]
fn a_hook_that_leaves_calls_out_or_runs_nothing_is_none() {
    let home = Fixture::installed(Agent::Claude);
    let settings = home.path(".claude/settings.json");
    let text = std::fs::read_to_string(&settings).expect("reads");
    let edited = |edit: &dyn Fn(&mut Value)| {
        let mut file: Value = serde_json::from_str(&text).expect("JSON");
        edit(&mut file["hooks"]);
        std::fs::write(&settings, file.to_string()).expect("writes");
        home.standing("claude", "claude-agent-acp", &Value::Null)
    };
    why(edited(&|hooks| hooks["PreToolUse"] = json!([])));
    why(edited(&|hooks| {
        hooks["PreToolUse"][0]["matcher"] = json!("Bash");
    }));
    why(edited(&|hooks| hooks["PostToolUseFailure"] = json!([])));
    why(edited(&|hooks| {
        hooks["PreToolUse"] = hooks["UserPromptSubmit"].clone();
    }));
    let after = why(edited(&|hooks| {
        hooks["PostToolUse"][0]["hooks"][0]["command"] =
            json!("/gone/uniji hook PostToolUse --agent claude || exit 1");
    }));
    assert!(after.contains("/gone/uniji, which is not there"), "{after}");
    assert_eq!(
        edited(&|hooks| hooks["PreToolUse"][0]["hooks"][0]["timeout"] = json!(5)),
        Standing::Outdated
    );
    std::fs::write(&settings, &text).expect("writes");
    std::fs::remove_file(&home.program).expect("removes");
    let gone = why(home.standing("claude", "claude-agent-acp", &Value::Null));
    assert!(gone.contains("which is not there"), "{gone}");
}

#[tokio::test]
async fn a_programs_version_is_read_from_what_it_prints() {
    let home = Fixture::new();
    assert_eq!(
        version_of(&home.program).await,
        Some(semver::Version::new(0, 0, 1))
    );
    assert_eq!(version_of(Path::new("/nowhere/uniji")).await, None);
}

#[tokio::test]
async fn a_hook_of_an_older_uniji_is_warned_of() {
    let home = Fixture::installed(Agent::Claude);
    let (state, _events) = crate::testing::harness_shimmed(
        home.path("sessions"),
        Vec::new(),
        Vec::new(),
        home.shims(&[]),
        crate::session_meta::SessionMeta::default(),
    );
    let said = warning(&state, "claude".into(), "claude-agent-acp".into()).await;
    let said = said.expect("a warning");
    assert!(said.contains("older than this daemon"), "{said}");
    assert!(said.contains(&home.program.display().to_string()), "{said}");

    let version = format!("#!/bin/sh\necho uniji {}\n", state.product_version);
    std::fs::write(&home.program, version).expect("writes");
    assert_eq!(
        warning(&state, "claude".into(), "claude-agent-acp".into()).await,
        None
    );
}
