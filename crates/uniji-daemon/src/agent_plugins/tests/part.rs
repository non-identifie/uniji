//! The `app.uniji` part: what reads, what is left out, what a setting may hold, and what an
//! approval covers.

use uniji_config::{Instance, UserConfig};

use super::*;

fn process() -> Value {
    json!({"requires": ">=0.2.0, <0.4.0", "process": {"command": "notes", "args": ["run"]}})
}

fn hooked() -> Value {
    json!({
        "requires": ">=0.2.0",
        "process": {"command": "notes"},
        "hooks": [
            {"event": "PostToolUse", "tool": "shell", "command": "notes", "args": ["hook"]},
            {"event": "PreArchive", "command": "notes", "timeout": 5, "on_failure": "allow"},
        ]
    })
}

fn rule(name: &str) -> Value {
    json!({
        "name": name,
        "glyph": "jira",
        "url": r"https://acme\.example/browse/(?P<key>[A-Z]+-\d+)",
        "key": r"\b(?P<key>[A-Z]+-\d+)\b",
        "href": "https://acme.example/browse/{key}",
        "label": "{key}",
    })
}

fn ruled(name: &str) -> Value {
    json!({"requires": ">=0.3.0", "linkifiers": [rule(name)]})
}

fn setting(more: &Value) -> Value {
    let mut setting = json!({"type": "string", "title": "T", "description": "D"});
    for (key, value) in more.as_object().expect("members") {
        setting[key] = value.clone();
    }
    setting
}

fn offering(name: &str, more: &Value) -> Value {
    json!({"settings": {name: setting(more)}})
}

impl Folder {
    fn part(&self, folder: &str, name: &str, part: &Value) {
        let mut manifest = manifest();
        manifest["name"] = json!(name);
        manifest["extensions"] = json!({"app.uniji": part});
        self.write(&format!("{folder}/plugin.json"), &manifest.to_string());
    }

    fn plugins(&self) -> AgentPlugins {
        AgentPlugins::at(self.0.path().to_path_buf(), self.path("data"))
            .of_daemon(self.path("data/daemon"), Version::new(0, 3, 1))
    }

    /// The one plugin here, with `config` as the person's file.
    fn set(&self, config: &str) -> (Installed, Found) {
        let config = UserConfig::parse(config, Path::new("/config.toml")).expect("the file holds");
        let secrets = Instance::at(self.path("data/daemon")).secrets();
        let found = self
            .plugins()
            .with_settings(&config.plugins, &secrets)
            .read();
        (found.installed[0].clone(), found)
    }

    fn hold(&self) -> Option<Hold> {
        self.plugins().read().installed[0].hold.clone()
    }
}

fn left_out(hold: Option<Hold>) -> String {
    match hold {
        Some(Hold::LeftOut(why)) => why,
        other => panic!("not left out: {other:?}"),
    }
}

#[test]
fn a_part_that_does_not_read_whole_is_left_out_and_the_standard_ones_load() {
    let with = |key: &str, value: Value| {
        let mut part = hooked();
        part[key] = value;
        part
    };
    let hook = |hook: Value| with("hooks", json!([hook]));
    let linkifier = |key: &str, value: Value| {
        let mut wrong = rule("tracker");
        wrong[key] = value;
        with("linkifiers", json!([rule("right"), wrong]))
    };
    let on_an_address = json!({
        "name": "r", "glyph": "g", "url": "https://a.b", "href": "https://c.d", "label": "x"
    });
    for (part, said) in [
        (with("enable", json!({"files": ["*"]})), "enable"),
        (with("process", json!("notes run")), "process"),
        (with("process", json!(null)), "process"),
        (
            with("process", json!({"command": "notes run"})),
            "one executable",
        ),
        (with("process", json!({"command": "/bin/notes"})), "./"),
        (with("process", json!({"command": "../notes"})), "./"),
        (
            with("process", json!({"command": "notes", "cwd": "/"})),
            "cwd",
        ),
        (with("requires", json!("soon")), "range"),
        (json!({"process": {"command": "notes"}}), "requires"),
        (json!({"linkifiers": [rule("tracker")]}), "requires"),
        (with("linkifiers", json!({})), "sequence"),
        (
            linkifier("key", json!("(")),
            "`linkifiers[1]`: `key` is no pattern: unclosed group",
        ),
        (linkifier("link", json!("x")), "unknown field `link`"),
        (linkifier("href", json!("file:///x")), "http"),
        (with("linkifiers", json!([on_an_address])), "`href`"),
        (
            with("linkifiers", json!(vec![rule("tracker"); 65])),
            "at most 64",
        ),
        (hook(json!({"event": "PostToolUse"})), "command"),
        (
            hook(json!({"event": "Nothing", "command": "notes"})),
            "Nothing",
        ),
        (
            hook(json!({"event": "DaemonStart", "command": "notes"})),
            "DaemonStart",
        ),
        (
            hook(json!({"event": "Stop", "tool": "shell", "command": "notes"})),
            "tool",
        ),
        (hook(json!({"event": "Stop", "followup": "go"})), "followup"),
    ] {
        let folder = Folder::new();
        folder.plugin("p", &on_stop());
        folder.part("p", "probe", &part);
        let found = folder.plugins().read();
        let why = left_out(found.installed[0].hold.clone());
        assert!(why.contains(said), "{part}: {why}");
        assert_eq!(found.installed[0].part, None);
        assert_eq!(directories(&found), ["p"], "{part}");
        assert_eq!(found.problems.len(), 1);
    }
}

#[test]
fn linkifier_rules_follow_the_built_in_ones_in_folder_order_and_ask_for_no_approval() {
    let folder = Folder::new();
    folder.part("b", "second", &ruled("second"));
    folder.part("a", "first", &ruled("first"));
    let rules = |found: &Found| {
        let links = found
            .linkifiers()
            .links("https://github.com/a/b/issues/1 ABC-1", &[]);
        links.into_iter().map(|link| link.rule).collect::<Vec<_>>()
    };
    let found = folder.plugins().read();
    assert_eq!(rules(&found), ["github-item", "first"]);
    let standing = Standing {
        plugin: &found.installed[0],
        approval: None,
    };
    assert_eq!(standing.components(), []);
    assert_eq!(standing.listing(None).state, PluginState::Loaded);

    folder.part("a", "first", &ruled("renamed"));
    assert_eq!(rules(&folder.plugins().read()), ["github-item", "renamed"]);
    let mut later = ruled("first");
    later["requires"] = json!(">=9.0.0");
    folder.part("a", "first", &later);
    assert_eq!(rules(&folder.plugins().read()), ["github-item", "second"]);
    let mut waiting = ruled("first");
    waiting["settings"] = json!({"team": setting(&json!({"required": true}))});
    folder.part("a", "first", &waiting);
    let found = folder.plugins().read();
    assert_eq!(found.installed[0].hold, Some(Hold::Setting("team".into())));
    assert_eq!(rules(&found), ["github-item", "second"]);
}

#[test]
fn a_part_outside_the_versions_it_works_with_is_not_loaded() {
    let folder = Folder::new();
    folder.part("p", "probe", &process());
    let on = |version: &str| {
        let version = Version::parse(version).expect("a version");
        let plugins = folder.plugins().of_daemon(folder.path("data"), version);
        plugins.read().installed[0].hold.clone()
    };
    for inside in ["0.2.0", "0.3.9", "0.2.0-rc.1", "0.3.0+build.4"] {
        assert_eq!(on(inside), None, "{inside}");
    }
    for outside in ["0.1.9", "0.4.0", "1.0.0"] {
        assert!(
            matches!(on(outside), Some(Hold::OtherVersion(_))),
            "{outside}"
        );
    }
}

#[test]
fn of_two_plugins_with_one_name_the_first_folder_runs() {
    let folder = Folder::new();
    folder.part("a", "probe", &process());
    folder.part("b", "probe", &process());
    folder.write(
        "b/hooks.json",
        &json!({"$schema": HOOKS_SCHEMA, "hooks": on_stop()}).to_string(),
    );
    let found = folder.plugins().read();
    assert_eq!(found.installed[0].hold, None);
    let why = left_out(found.installed[1].hold.clone());
    assert!(why.contains("`a`"), "{why}");
    assert_eq!(directories(&found), ["b"]);
}

#[test]
fn a_folder_named_as_a_key_of_the_table_is_reported_and_not_loaded() {
    let folder = Folder::new();
    folder.plugin("folder", &on_stop());
    let found = folder.plugins().read();
    assert_eq!(found.installed, []);
    assert_eq!(found.plugins, []);
    assert_eq!(found.problems[0].of, "folder");
}

#[test]
fn a_setting_a_plugin_misdeclares_leaves_its_part_out() {
    for (name, more) in [
        ("Name", json!({})),
        ("a", json!({"type": "file"})),
        ("a", json!({"title": ""})),
        ("a", json!({"min": 1})),
        ("a", json!({"required": true, "default": "x"})),
        ("a", json!({"default": 1})),
        ("a", json!({"options": ["x"], "default": "y"})),
        ("a", json!({"multiple": true, "default": "x"})),
        ("a", json!({"type": "number", "multiple": true})),
        ("a", json!({"type": "boolean", "sensitive": true})),
    ] {
        let folder = Folder::new();
        folder.part("p", "probe", &offering(name, &more));
        let why = left_out(folder.hold());
        assert!(!why.is_empty(), "{more}");
    }
}

#[test]
fn a_program_is_given_every_setting_with_a_value() {
    let folder = Folder::new();
    let settings = json!({"settings": {
        "marks": setting(&json!({"multiple": true, "default": ["x"]})),
        "limit": setting(&json!({"type": "number"})),
        "loud": setting(&json!({"type": "boolean"})),
        "unset": setting(&json!({})),
        "token": setting(&json!({"sensitive": true, "required": true})),
    }});
    folder.part("p", "probe", &settings);
    let secrets = Instance::at(folder.path("data/daemon")).secrets();
    secrets.set("kept", "s3cret".into()).expect("kept");
    let (plugin, _) =
        folder.set("[plugins.p.settings]\nlimit = 3\nloud = true\ntoken = { secret = \"kept\" }\n");
    assert_eq!(plugin.hold, None);
    assert!(!format!("{plugin:?}").contains("s3cret"));
    let given: Value = serde_json::from_str(&plugin.settings.json()).expect("one object");
    assert_eq!(
        given,
        json!({"marks": ["x"], "limit": 3, "loud": true, "token": "s3cret"})
    );
}

#[test]
fn a_wrong_setting_disables_the_whole_plugin_and_is_named_without_its_value() {
    let sensitive = json!({"sensitive": true});
    let options = json!({"options": ["low", "high"]});
    for (more, given, said) in [
        (&json!({}), "other = \"plain-value\"", "other"),
        (&json!({}), "a = 3", "a string"),
        (
            &json!({"type": "number"}),
            "a = \"plain-value\"",
            "a number",
        ),
        (&json!({"type": "boolean"}), "a = \"plain-value\"", "`true`"),
        (&json!({"multiple": true}), "a = \"plain-value\"", "a list"),
        (&options, "a = \"plain-value\"", "low, high"),
        (&json!({}), "a = { secret = \"n\" }", "a string"),
        (&sensitive, "a = \"plain-value\"", "tool secret set"),
    ] {
        let folder = Folder::new();
        folder.plugin("p", &on_stop());
        folder.part("p", "probe", &offering("a", more));
        let (plugin, found) = folder.set(&format!("[plugins.p.settings]\n{given}\n"));
        let Some(Hold::Disabled(why)) = &plugin.hold else {
            panic!("{given}: {:?}", plugin.hold);
        };
        assert!(why.contains(said), "{given}: {why}");
        assert!(!format!("{found:?}").contains("plain-value"), "{given}");
        assert_eq!(found.plugins, [], "its `hooks.json` runs: {given}");
    }
}

#[test]
fn a_plugin_waits_for_a_setting_with_no_value() {
    let required = offering("a", &json!({"required": true}));
    let sensitive = offering("a", &json!({"sensitive": true}));
    for (part, config) in [
        (required, ""),
        (
            sensitive,
            "[plugins.p.settings]\na = { secret = \"none\" }\n",
        ),
    ] {
        let folder = Folder::new();
        folder.plugin("p", &on_stop());
        folder.part("p", "probe", &part);
        let (plugin, found) = folder.set(config);
        assert_eq!(plugin.hold, Some(Hold::Setting("a".into())));
        assert_eq!(found.plugins, []);
    }
}

/// What of the plugin in `p` may run now: whether its process does, and how many of its hooks.
fn runs(folder: &Folder) -> (bool, usize) {
    let plugins = folder.plugins();
    let approvals = plugins.approvals().all().expect("reads");
    let found = plugins.read();
    let standing = Standing {
        plugin: &found.installed[0],
        approval: approvals.get("p"),
    };
    (standing.process().is_some(), standing.hooks().len())
}

fn approve(folder: &Folder) {
    let plugins = folder.plugins();
    let found = plugins.read();
    let approved = plugins.approvals().approve(&found.installed[0], None);
    approved.expect("is kept");
}

#[test]
fn nothing_of_a_part_runs_before_it_is_approved_or_once_revoked() {
    let folder = Folder::new();
    folder.part("p", "probe", &hooked());
    assert_eq!(runs(&folder), (false, 0));
    approve(&folder);
    assert_eq!(runs(&folder), (true, 2));
    let approvals = folder.plugins().approvals();
    assert!(approvals.revoke("p").expect("is written"));
    assert_eq!(runs(&folder), (false, 0));
    assert!(!approvals.revoke("p").expect("is written"));
}

#[test]
fn a_changed_component_asks_again_and_the_others_keep_running() {
    let folder = Folder::new();
    folder.part("p", "probe", &hooked());
    approve(&folder);

    let mut part = hooked();
    part["process"]["args"] = json!(["run"]);
    folder.part("p", "probe", &part);
    assert_eq!(runs(&folder), (false, 2));

    let mut part = hooked();
    part["hooks"][1]["timeout"] = json!(6);
    folder.part("p", "probe", &part);
    assert_eq!(runs(&folder), (true, 1));

    let mut part = hooked();
    part["hooks"].as_array_mut().expect("a list").remove(0);
    part["requires"] = json!(">=0.3.0");
    part["settings"] = json!({"a": setting(&json!({}))});
    folder.part("p", "renamed", &part);
    assert_eq!(runs(&folder), (true, 1));
}

#[test]
fn approvals_are_the_owners_alone() {
    use std::os::unix::fs::PermissionsExt as _;
    let folder = Folder::new();
    folder.part("p", "probe", &process());
    approve(&folder);
    let kept = std::fs::metadata(folder.path("data/daemon/approvals.json")).expect("is there");
    assert_eq!(kept.permissions().mode() & 0o777, 0o600);
}

#[test]
fn a_listing_says_what_a_plugin_waits_for() {
    let folder = Folder::new();
    folder.part("p", "probe", &hooked());
    let state = |process| {
        let plugins = folder.plugins();
        let approvals = plugins.approvals().all().expect("reads");
        let found = plugins.read();
        let standing = Standing {
            plugin: &found.installed[0],
            approval: approvals.get("p"),
        };
        let listed = standing.listing(process);
        (listed.state, listed.unapproved)
    };
    let (waiting, unapproved) = state(None);
    assert_eq!(waiting, PluginState::WaitingForApproval);
    assert_eq!(unapproved, ["notes", "notes hook", "notes"]);
    approve(&folder);
    assert_eq!(state(None), (PluginState::NotRunning, vec![]));
    let running = Some((PluginState::Running, None));
    assert_eq!(state(running.clone()), (PluginState::Running, vec![]));
    let mut part = hooked();
    part["hooks"][0]["args"] = json!(["hook", "--all"]);
    folder.part("p", "probe", &part);
    assert_eq!(
        state(running),
        (PluginState::Running, vec!["notes hook --all".to_string()])
    );
    folder.write("p/plugin.json", &manifest().to_string());
    assert_eq!(state(None).0, PluginState::Loaded);
}

#[test]
fn a_program_is_looked_up_on_the_path_the_approval_kept() {
    let folder = Folder::new();
    folder.write("data/bin/uniji-test-notes", "#!/bin/sh\n");
    let program = folder.path("data/bin/uniji-test-notes");
    let made = std::process::Command::new("chmod")
        .arg("+x")
        .arg(&program)
        .status();
    assert!(made.expect("runs").success());
    let part = json!({"requires": "*", "process": {"command": "uniji-test-notes"}});
    folder.part("p", "probe", &part);
    let found = |path: Option<PathBuf>| {
        let plugins = folder.plugins();
        let read = plugins.read();
        let approvals = plugins.approvals();
        let approved = approvals.approve(&read.installed[0], path.map(Into::into));
        approved.expect("is kept");
        let all = approvals.all().expect("reads");
        let standing = Standing {
            plugin: &read.installed[0],
            approval: all.get("p"),
        };
        standing.process().expect("is approved").found()
    };
    let why = found(None).expect_err("is on no `PATH`");
    assert!(why.contains("uniji plugin approve p"), "{why}");
    assert_eq!(found(Some(folder.path("data/bin"))), Ok(program));
}

#[test]
fn a_plugin_whose_hooks_file_does_not_read_is_listed_with_that_problem() {
    let folder = Folder::new();
    folder.part("p", "probe", &process());
    folder.write("p/hooks.json", "{");
    folder.part("q", "other", &json!({"requires": "*", "proces": {}}));
    let found = folder.plugins().read();
    assert_eq!(found.problems.len(), 2);
    let unlisted = found.unlisted();
    assert_eq!(unlisted.len(), 1, "{unlisted:?}");
    assert_eq!(unlisted[0].of, "p");
    assert!(unlisted[0].detail.contains("hooks.json"), "{unlisted:?}");
}

#[test]
fn settings_for_a_folder_that_holds_no_plugin_are_reported() {
    let folder = Folder::new();
    folder.part("notes", "probe", &process());
    let source = "[plugins.note.settings]\ncolour = \"red\"\n";
    let config = uniji_config::UserConfig::parse(source, Path::new("/config.toml"));
    let secrets = uniji_config::Instance::at(folder.path("data")).secrets();
    let plugins = folder.plugins();
    let plugins = plugins.with_settings(&config.expect("the file holds").plugins, &secrets);
    let found = plugins.read();
    assert_eq!(found.problems.len(), 1, "{:?}", found.problems);
    assert_eq!(found.problems[0].of, "plugins.note");
    assert_eq!(found.unlisted().len(), 1);
    assert_eq!(found.installed[0].hold, None);
}
