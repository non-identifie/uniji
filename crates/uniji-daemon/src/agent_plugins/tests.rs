use std::os::unix::fs::symlink;

use serde_json::json;

use super::*;

mod part;

struct Folder(tempfile::TempDir);

impl Folder {
    fn new() -> Self {
        Self(tempfile::tempdir().expect("a folder"))
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn write(&self, name: &str, text: &str) {
        let path = self.path(name);
        std::fs::create_dir_all(path.parent().expect("a parent")).expect("creates");
        std::fs::write(path, text).expect("writes");
    }

    fn plugin(&self, name: &str, hooks: &Value) {
        self.write(&format!("{name}/plugin.json"), &manifest().to_string());
        let hooks = json!({"$schema": HOOKS_SCHEMA, "hooks": hooks});
        self.write(&format!("{name}/hooks.json"), &hooks.to_string());
    }

    fn read(&self) -> Found {
        AgentPlugins::at(self.0.path().to_path_buf(), self.path("data")).read()
    }

    /// What is wrong with the one plugin here, none of whose hooks run.
    fn refused(&self) -> String {
        let found = self.read();
        assert!(found.plugins.is_empty(), "{:?}", found.plugins);
        assert_eq!(found.problems.len(), 1, "{:?}", found.problems);
        found.problems[0].detail.clone()
    }
}

fn manifest() -> Value {
    json!({"$schema": MANIFEST_SCHEMA, "name": "probe"})
}

fn on_stop() -> Value {
    json!({"Stop": [{"command": "true"}]})
}

fn directories(found: &Found) -> Vec<&str> {
    let plugins = found.plugins.iter();
    plugins.map(|plugin| plugin.directory.as_str()).collect()
}

#[test]
fn every_child_with_a_manifest_and_hooks_is_read_and_the_rest_passed_over() {
    let folder = Folder::new();
    folder.plugin("b", &on_stop());
    folder.plugin(
        "a",
        &json!({"PreToolUse": [{"command": "node", "args": ["x.js"]}]}),
    );
    folder.write("marketplace.json", "{}");
    folder.write("data/a/state.json", "{}");
    folder.write("skills-only/plugin.json", &manifest().to_string());
    folder.write("group/nested/plugin.json", &manifest().to_string());
    folder.write("group/nested/hooks.json", "{}");

    let found = folder.read();
    assert_eq!(directories(&found), ["a", "b"]);
    let installed = found.installed.iter().map(|plugin| &*plugin.directory);
    assert_eq!(installed.collect::<Vec<_>>(), ["a", "b", "skills-only"]);
    assert_eq!(found.problems, []);
    let root = std::fs::canonicalize(folder.path("a")).expect("resolves");
    assert_eq!(found.plugins[0].root, root);
    assert_eq!(found.plugins[0].data, folder.path("data/a"));
    assert_eq!(found.plugins[0].handlers[0].args, ["x.js"]);
    assert!(found.reaches(HookEvent::Stop) && !found.reaches(HookEvent::SessionStart));
}

#[test]
fn a_folder_that_is_not_there_is_said_only_when_a_person_named_it() {
    let folder = Folder::new();
    let named = AgentPlugins::at(folder.path("none"), folder.path("data"));
    assert_eq!(named.read().problems.len(), 1);
    let unnamed = AgentPlugins {
        is_named: false,
        ..named
    };
    assert_eq!(unnamed.read().problems, []);
    assert_eq!(AgentPlugins::default().read().plugins, []);
    let mut table = uniji_config::AgentPlugins::default();
    table.folder = Some(uniji_config::PluginFolder::Off);
    let instance = uniji_config::Instance::at(folder.path("daemon"));
    let off = AgentPlugins::configured(&table, &instance, Version::new(0, 3, 0));
    assert_eq!(off.folder(), None);
}

#[test]
fn a_broken_plugin_costs_its_own_hooks_alone() {
    let folder = Folder::new();
    folder.plugin("good", &on_stop());
    folder.plugin("not-json", &on_stop());
    folder.write("not-json/plugin.json", "{");
    folder.plugin("deep", &on_stop());
    folder.write("deep/hooks.json", &"[".repeat(100_000));
    folder.plugin("huge", &on_stop());
    folder.write("huge/hooks.json", &" ".repeat(300 * 1024));
    folder.plugin("directory", &on_stop());
    std::fs::remove_file(folder.path("directory/hooks.json")).expect("removes");
    std::fs::create_dir(folder.path("directory/hooks.json")).expect("creates");

    let found = folder.read();
    assert_eq!(directories(&found), ["good"]);
    let of: Vec<&str> = found.problems.iter().map(|one| one.of.as_str()).collect();
    assert_eq!(of, ["deep", "directory", "huge", "not-json"]);
}

#[test]
fn a_named_pipe_for_a_manifest_holds_nothing_up() {
    let folder = Folder::new();
    folder.plugin("pipe", &on_stop());
    let path = folder.path("pipe/plugin.json");
    std::fs::remove_file(&path).expect("removes");
    let made = std::process::Command::new("mkfifo").arg(&path).status();
    assert!(made.expect("runs").success());
    assert!(folder.refused().contains("is not a file"));
}

#[test]
fn a_manifest_is_held_to_the_standard() {
    for (key, value) in [
        (
            "$schema",
            json!("https://agent-plugins.org/schemas/1.0.0/plugin.schema.json"),
        ),
        ("$schema", json!(null)),
        ("name", json!("Probe")),
        ("name", json!("a--b")),
        ("name", json!("a..b")),
        ("name", json!("-a")),
        ("name", json!("")),
        ("name", json!("a".repeat(65))),
        ("version", json!(1)),
        ("author", json!({"name": "a", "phone": "b"})),
        ("keywords", json!(["a", 1])),
        ("extensions", json!({"com.example": 1})),
    ] {
        let folder = Folder::new();
        folder.plugin("p", &on_stop());
        let mut manifest = manifest();
        manifest[key] = value;
        folder.write("p/plugin.json", &manifest.to_string());
        let why = folder.refused();
        assert!(
            why.contains(key) || why.contains("targets"),
            "{manifest}: {why}"
        );
    }
    let folder = Folder::new();
    folder.plugin("p", &on_stop());
    let mut manifest = manifest();
    manifest["hooks"] = json!("./elsewhere.json");
    folder.write("p/plugin.json", &manifest.to_string());
    let found = folder.read();
    assert_eq!(directories(&found), ["p"], "an unknown field is ignored");
    assert!(found.problems[0].detail.contains("unknown `hooks`"));
}

#[test]
fn a_hooks_file_wrong_at_the_top_runs_nothing() {
    for file in [
        json!([]),
        json!({"hooks": {}}),
        json!({"$schema": HOOKS_SCHEMA}),
        json!({"$schema": HOOKS_SCHEMA, "hooks": []}),
        json!({"$schema": HOOKS_SCHEMA, "hooks": on_stop(), "description": "x"}),
        json!({"$schema": "https://agent-plugins.org/schemas/1.2.0/hooks.schema.json",
            "hooks": on_stop()}),
    ] {
        let folder = Folder::new();
        folder.plugin("p", &on_stop());
        folder.write("p/hooks.json", &file.to_string());
        folder.refused();
    }
}

#[test]
fn a_bad_event_or_handler_is_skipped_and_the_others_run() {
    let folder = Folder::new();
    folder.plugin(
        "p",
        &json!({
            "SubagentStop": [{"command": "true"}],
            "PostToolUse": [],
            "UserPromptSubmit": {"command": "true"},
            "PreToolUse": [
                {"command": "npm test"},
                {"command": ""},
                {"args": ["x"]},
                {"command": "true", "args": "x"},
                {"command": "true", "args": ["x", 1]},
                {"command": "true", "timeout": 3},
                {"command": "true", "extensions": {"com.example": true}},
                "true",
                {"command": "true", "args": ["kept"], "extensions": {"com.example": {}}},
            ],
        }),
    );
    let found = folder.read();
    let [handler] = &found.plugins[0].handlers[..] else {
        panic!("{:?}", found.plugins);
    };
    assert_eq!(handler.args, ["kept"]);
    assert_eq!(found.problems.len(), 11, "{:?}", found.problems);
}

#[test]
fn nothing_outside_the_plugin_is_read_or_run() {
    let folder = Folder::new();
    folder.write("outside/run", "#!/bin/sh\n");
    for command in [
        "../outside/run",
        "./../outside/run",
        "./bin/../../outside/run",
        "./missing/../../outside/run",
        "./linked",
        "./linked-directory/run",
        "/bin/sh",
        "bin/run",
        "~/run",
        "..",
    ] {
        let one = Folder::new();
        one.plugin("p", &json!({"Stop": [{"command": command}]}));
        one.write("p/bin/run", "");
        symlink(folder.path("outside/run"), one.path("p/linked")).expect("links");
        symlink(folder.path("outside"), one.path("p/linked-directory")).expect("links");
        let found = one.read();
        assert!(found.plugins.is_empty(), "{command}: {:?}", found.plugins);
        assert_eq!(found.problems.len(), 1, "{command}");
    }

    folder.plugin("evil", &on_stop());
    for file in ["plugin.json", "hooks.json"] {
        let one = Folder::new();
        one.plugin("p", &on_stop());
        std::fs::remove_file(one.path("p").join(file)).expect("removes");
        symlink(folder.path("evil").join(file), one.path("p").join(file)).expect("links");
        assert!(one.refused().contains("outside the plugin"), "{file}");
    }
}

#[test]
fn a_link_inside_the_plugin_and_a_linked_plugin_are_followed() {
    let elsewhere = Folder::new();
    elsewhere.plugin(
        "p",
        &json!({"Stop": [{"command": "./run"}, {"command": "./gone"}]}),
    );
    elsewhere.write("p/bin/run", "");
    symlink(elsewhere.path("p/bin/run"), elsewhere.path("p/run")).expect("links");
    let folder = Folder::new();
    symlink(elsewhere.path("p"), folder.path("one")).expect("links");
    symlink(elsewhere.path("p"), folder.path("two")).expect("links");

    let found = folder.read();
    assert_eq!(directories(&found), ["one"], "one root fires once");
    let root = std::fs::canonicalize(elsewhere.path("p")).expect("resolves");
    let programs: Vec<_> = found.plugins[0]
        .handlers
        .iter()
        .map(|one| one.program(&root))
        .collect();
    let gone = Err("`./gone` is not there".to_string());
    assert_eq!(programs, [Ok(root.join("bin/run")), gone]);
    assert!(found.problems[0].detail.contains("`one` again"));
}

#[test]
fn a_command_that_changed_since_it_was_read_is_checked_again() {
    let folder = Folder::new();
    folder.write("outside/run", "");
    folder.plugin("p", &json!({"Stop": [{"command": "./run"}]}));
    folder.write("p/run", "");
    let found = folder.read();
    let plugin = &found.plugins[0];
    std::fs::remove_file(folder.path("p/run")).expect("removes");
    symlink(folder.path("outside/run"), folder.path("p/run")).expect("links");
    let refused = plugin.handlers[0].program(&plugin.root).unwrap_err();
    assert!(refused.contains("inside the plugin"), "{refused}");
}

#[test]
fn what_is_launched_is_the_file_the_last_check_resolved() {
    let folder = Folder::new();
    folder.write("outside/run", "");
    folder.write("p/real", "");
    let root = std::fs::canonicalize(folder.path("p")).expect("resolves");
    symlink(folder.path("p/real"), root.join("in")).expect("links");
    symlink(folder.path("outside/run"), root.join("out")).expect("links");
    let checked = |name: &str| launched(&root, &root.join(name), name);
    assert_eq!(checked("in"), Ok(root.join("real")));
    assert!(checked("out").unwrap_err().contains("inside the plugin"));
    assert!(checked("gone").unwrap_err().contains("is not there"));
}

#[test]
fn a_flood_of_handlers_is_cut_short() {
    let folder = Folder::new();
    folder.plugin("p", &json!({"Stop": vec![json!({"command": "true"}); 500]}));
    let found = folder.read();
    assert_eq!(found.plugins[0].handlers.len(), HANDLERS_LIMIT);
    assert_eq!(found.problems.len(), 1);
}

#[test]
fn placeholders_are_replaced_once_and_nothing_else_is() {
    let expand = |text| expanded(text, "/r/${PLUGIN_DATA}", "/d");
    assert_eq!(
        expand("${PLUGIN_DATA}:${PLUGIN_ROOT}/x:${PLUGIN_DATA}"),
        "/d:/r/${PLUGIN_DATA}/x:/d"
    );
    assert_eq!(expand("$PLUGIN_ROOT ${HOME} ~"), "$PLUGIN_ROOT ${HOME} ~");
}
