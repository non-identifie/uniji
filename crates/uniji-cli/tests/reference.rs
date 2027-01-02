//! Every recipe `uniji docs` prints, run as written against a daemon of stub agents.

use crate::common::{self, inside, repository, row_of};

use std::collections::BTreeMap;

use uniji_cli::reference::{RECIPES, Step};
use uniji_cli::session::{self, StartRequest};
use uniji_cli::{SessionContext, run_session_argv};
use uniji_daemon::testing::config_options_stub_runner_declaring;

const RECIPE_MODELS: [(&str, &str); 2] = [("sonnet", "Sonnet"), ("opus", "Opus")];

/// Splits a recipe's command line as a shell would, after putting in its variables.
/// Recipes quote only with double quotes and escape nothing.
fn argv(command: &str, variables: &BTreeMap<String, String>) -> Vec<String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut quoted = false;
    let mut started = false;
    let mut chars = command.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '"' => {
                quoted = !quoted;
                started = true;
            }
            '$' => {
                let mut name = String::new();
                while let Some(&next) = chars.peek() {
                    if !(next.is_ascii_alphanumeric() || next == '_') {
                        break;
                    }
                    name.push(next);
                    chars.next();
                }
                let value = variables
                    .get(&name)
                    .unwrap_or_else(|| panic!("no ${name} for {command}"));
                word.push_str(value);
                started = true;
            }
            c if c.is_whitespace() && !quoted => {
                if started {
                    words.push(std::mem::take(&mut word));
                    started = false;
                }
            }
            c => {
                word.push(c);
                started = true;
            }
        }
    }
    assert!(!quoted, "an unclosed quote in {command}");
    if started {
        words.push(word);
    }
    words
}

async fn run(
    step: &Step,
    context: &SessionContext<'_>,
    variables: &mut BTreeMap<String, String>,
) -> String {
    let argv = argv(step.command, variables);
    let mut out = Vec::new();
    run_session_argv(&argv, context, &mut out)
        .await
        .unwrap_or_else(|error| panic!("{}: {error:#}", step.command));
    let printed = String::from_utf8(out).expect("utf-8");
    if let Some(capture) = &step.capture {
        let document: serde_json::Value = serde_json::from_str(&printed).expect("one document");
        let value = document[capture.member]
            .as_str()
            .unwrap_or_else(|| panic!("no {} in {printed}", capture.member));
        variables.insert(capture.variable.to_string(), value.to_string());
    }
    printed
}

#[tokio::test]
async fn every_recipe_runs_as_written() {
    let runner = config_options_stub_runner_declaring("stub", &RECIPE_MODELS);
    let daemon = common::start_daemon_keeping(vec![("default".to_string(), runner)]).await;
    let tmp = tempfile::tempdir().expect("temp dir");
    let repo = tmp.path().join("project");
    repository(&repo);

    let mut started = Vec::new();
    let request = StartRequest {
        cwd: tmp.path().to_path_buf(),
        prompt: Some("hello".to_string()),
        ..StartRequest::default()
    };
    session::start(
        &daemon.instance,
        &daemon.wanted,
        request,
        &|_: &str| None,
        true,
        &mut started,
    )
    .await
    .expect("the calling session starts");
    let started: serde_json::Value = serde_json::from_slice(&started).expect("json");
    let calling_id = started["sessionId"].as_str().expect("an id").to_string();
    let calling = row_of(&daemon, &calling_id).await;
    let inside = inside(&calling);

    let context = SessionContext {
        instance: &daemon.instance,
        wanted: Some(&daemon.wanted),
        env: &inside,
        cwd: tmp.path(),
    };
    let mut variables = BTreeMap::from([("REPO".to_string(), repo.display().to_string())]);
    for recipe in RECIPES {
        for step in recipe.steps {
            run(step, &context, &mut variables).await;
        }
    }

    assert!(variables.contains_key("ID"), "a recipe captures the id");
    let calling = row_of(&daemon, &calling_id).await;
    assert_eq!(calling.title, "Parser fixed, ready for review");
    assert_eq!(calling.archived, Some(true));
}
