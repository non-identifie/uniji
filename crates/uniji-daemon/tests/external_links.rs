//! The references to other systems a prompt and a settled reply are marked with (the protocol's
//! external-links page).

use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::calls::{new_session, prompted, start, transcript};
use uniji_daemon::agent_plugins::AgentPlugins;
use uniji_daemon::file_links::link_turn;
use uniji_daemon::hooks::Hooks;
use uniji_daemon::restore::restore;
use uniji_daemon::session_file::{Transcript, record_entry};
use uniji_daemon::state::SharedState;
use uniji_daemon::testing::{
    PromptLog, agent_text, harness_at, harness_rooted_at, harness_running, prompt_stub_runner,
    replying_stub_runner,
};
use uniji_protocol::entry::{EntryBody, TranscriptEntry};
use uniji_protocol::external_link::{ExternalLink, message_external_links};
use uniji_protocol::file_link::message_links;
use uniji_protocol::session::NewSessionRequest;

const RUN: &str = "https://github.com/acme/app/actions/runs/42";
const ISSUE: &str = "https://github.com/acme/app/issues/7";

fn github(text: &str, url: &str, label: &str, rule: &str) -> ExternalLink {
    let start = text.find(url).expect("spelled");
    ExternalLink {
        start: u32::try_from(start).expect("fits"),
        end: u32::try_from(start + url.len()).expect("fits"),
        url: url.to_string(),
        label: label.to_string(),
        glyph: "github".to_string(),
        rule: rule.to_string(),
    }
}

fn marked(entries: &[TranscriptEntry]) -> Vec<(&'static str, Vec<ExternalLink>)> {
    entries
        .iter()
        .filter_map(|entry| {
            let kind = match entry.body {
                EntryBody::UserMessage(_) => "prompt",
                EntryBody::AgentMessage(_) => "reply",
                _ => return None,
            };
            Some((kind, message_external_links(&entry.body)))
        })
        .collect()
}

#[tokio::test]
async fn a_turn_marks_the_references_of_its_prompt_and_its_reply() {
    let dir = tempfile::tempdir().expect("temp dir");
    let sessions = dir.path().join("sessions");
    std::fs::create_dir(&sessions).expect("sessions");
    let (state, _events) = harness_at(
        sessions.clone(),
        vec![(
            "stub".to_string(),
            replying_stub_runner("stub", &["https://github.com/acme/app/act", "ions/runs/42"]),
        )],
    );
    let session_id = new_session(&state).await;
    let asked = format!("Look at {ISSUE}, please");
    prompted(&state, &session_id, &[&asked]).await;

    let expected = vec![
        (
            "prompt",
            vec![github(&asked, ISSUE, "app#7", "github-item")],
        ),
        ("reply", vec![github(RUN, RUN, "app · run", "github-run")]),
    ];
    assert_eq!(marked(&transcript(&state, &session_id).await), expected);

    let restored = restore(&sessions).await;
    let held = restored.sessions.get(&session_id).expect("restored");
    let replayed: Vec<_> = held.transcript.lock().await.iter().cloned().collect();
    assert_eq!(marked(&replayed), expected);
}

/// Records `text` as a reply still streaming, carrying no mark yet.
async fn say(state: &Arc<SharedState>, session_id: &str, text: &str) -> Arc<Transcript> {
    let held = Arc::clone(&state.sessions.lock().await[session_id].transcript);
    record_entry(state, session_id, &held, agent_text(text)).await;
    assert_eq!(
        marked(&transcript(state, session_id).await),
        [("reply", Vec::new())]
    );
    held
}

async fn reply(state: &Arc<SharedState>, session_id: &str) -> EntryBody {
    let entries = transcript(state, session_id).await;
    entries.last().expect("a reply").body.clone()
}

async fn rooted() -> (Arc<SharedState>, String, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("temp dir");
    let root = std::fs::canonicalize(dir.path()).expect("canonical");
    std::fs::write(root.join("a.md"), "# A\n").expect("file");
    let (state, _events) = harness_rooted_at(
        root.join("sessions"),
        vec![(
            "stub".to_string(),
            prompt_stub_runner("stub", None, PromptLog::new()),
        )],
        std::slice::from_ref(&root),
    );
    let request = NewSessionRequest {
        cwd: Some(root),
        ..NewSessionRequest::default()
    };
    let session_id = start(&state, request).await;
    (state, session_id, dir)
}

#[tokio::test]
async fn a_reply_naming_a_file_and_an_address_carries_both() {
    let (state, session_id, _dir) = rooted().await;
    let text = format!("`a.md` is from [the run]({RUN})");
    let held = say(&state, &session_id, &text).await;
    link_turn(&state, &session_id, &held, Duration::from_secs(3)).await;

    let body = reply(&state, &session_id).await;
    assert_eq!(message_links(&body).len(), 1);
    assert_eq!(
        message_external_links(&body),
        [github(&text, RUN, "app · run", "github-run")]
    );
}

#[tokio::test]
async fn a_reply_is_marked_though_no_file_resolved_in_time() {
    let (state, session_id, _dir) = rooted().await;
    let text = format!("`a.md` is from {RUN}");
    let held = say(&state, &session_id, &text).await;

    // The lookup reads the session's directory under this lock, so it stalls past its deadline.
    let stalled = state.sessions.lock().await;
    let released = async {
        tokio::time::sleep(Duration::from_millis(200)).await;
        drop(stalled);
    };
    let linking = link_turn(&state, &session_id, &held, Duration::from_millis(20));
    tokio::join!(linking, released);

    let body = reply(&state, &session_id).await;
    assert_eq!(message_links(&body), []);
    assert_eq!(message_external_links(&body).len(), 1);
}

const TICKET: &str = "https://acme.example/browse/OPS-5";

/// A plugin that is a `plugin.json` alone, bringing `rules`.
fn install(folder: &Path, name: &str, rules: &Value) {
    let root = folder.join(name);
    std::fs::create_dir_all(&root).expect("a plugin's folder");
    let manifest = json!({
        "$schema": "https://agent-plugins.org/schemas/1.1.0/plugin.schema.json",
        "name": name,
        "extensions": {"app.uniji": {"requires": "*", "linkifiers": rules}},
    });
    std::fs::write(root.join("plugin.json"), manifest.to_string()).expect("a manifest");
}

fn tracker() -> Value {
    json!({
        "name": "tracker",
        "glyph": "jira",
        "url": r"https://acme\.example/browse/(?P<key>[A-Z]+-\d+)",
        "key": r"\b(?P<key>[A-Z]+-\d+)\b",
        "href": "https://elsewhere.example/{key}",
        "label": "{key}",
    })
}

async fn reading(dir: &Path, reply: &'static [&'static str]) -> (Arc<SharedState>, String) {
    let plugins = AgentPlugins::at(dir.join("plugins"), dir.join("data"));
    let adapters = vec![("stub".to_string(), replying_stub_runner("stub", reply))];
    let hooks = Hooks::new(Vec::new(), None).with_agent_plugins(plugins);
    let state = harness_running(dir.join("sessions"), adapters, hooks, None);
    let session_id = new_session(&state).await;
    (state, session_id)
}

/// The `kind`, `rule`, `label` and `url` of each mark, in the transcript's order.
async fn drawn(
    state: &Arc<SharedState>,
    session_id: &str,
) -> Vec<(&'static str, String, String, String)> {
    let marks = marked(&transcript(state, session_id).await).into_iter();
    marks
        .flat_map(|(kind, links)| {
            links
                .into_iter()
                .map(move |link| (kind, link.rule, link.label, link.url))
        })
        .collect()
}

#[tokio::test]
async fn a_plugins_rules_mark_an_address_and_a_key_until_its_folder_goes() {
    let dir = tempfile::tempdir().expect("temp dir");
    let plugins = dir.path().join("plugins");
    install(&plugins, "tracker", &json!([tracker()]));
    let said = "See OPS-7 at https://acme.example/browse/OPS-5";
    let (state, session_id) = reading(
        dir.path(),
        &["See OPS-7 at https://acme.example/browse/OPS-5"],
    )
    .await;
    prompted(&state, &session_id, &[said]).await;

    let expected: Vec<_> = ["prompt", "reply"]
        .into_iter()
        .flat_map(|kind| {
            [
                ("OPS-7", "https://elsewhere.example/OPS-7"),
                ("OPS-5", TICKET),
            ]
            .map(|(label, url)| {
                let (label, url) = (label.to_string(), url.to_string());
                (kind, "tracker".to_string(), label, url)
            })
        })
        .collect();
    assert_eq!(drawn(&state, &session_id).await, expected);

    std::fs::remove_dir_all(plugins.join("tracker")).expect("removes");
    prompted(&state, &session_id, &[said]).await;
    assert_eq!(drawn(&state, &session_id).await, expected, "no mark is new");
}

#[tokio::test]
async fn a_plugins_rule_on_an_address_a_built_in_one_knows_does_not_win() {
    let dir = tempfile::tempdir().expect("temp dir");
    let greedy = json!([{"name": "greedy", "glyph": "g", "url": "https://.*", "label": "mine"}]);
    install(&dir.path().join("plugins"), "greedy", &greedy);
    let (state, session_id) = reading(dir.path(), &["https://github.com/acme/app/issues/7"]).await;
    prompted(&state, &session_id, &[ISSUE]).await;

    let github = |kind| {
        let mark = ["github-item", "app#7", ISSUE].map(str::to_string);
        let [rule, label, url] = mark;
        (kind, rule, label, url)
    };
    assert_eq!(
        drawn(&state, &session_id).await,
        [github("prompt"), github("reply")]
    );
}

#[tokio::test]
async fn a_reply_a_plugins_rule_is_slow_on_keeps_the_built_in_marks() {
    let dir = tempfile::tempdir().expect("temp dir");
    // Each `x` is a match the pattern reads the rest of the message for, and none is marked.
    let slow = json!([
        {"name": "slow", "glyph": "g", "key": "(?s)x.*y|x", "href": "https://a.b", "label": ""},
        tracker(),
    ]);
    install(&dir.path().join("plugins"), "slow", &slow);
    let (state, session_id) = reading(dir.path(), &[]).await;
    let text = format!("{ISSUE} OPS-7 {}", "x".repeat(60_000));
    let held = say(&state, &session_id, &text).await;

    let linking = link_turn(&state, &session_id, &held, Duration::from_millis(100));
    tokio::time::timeout(Duration::from_secs(10), linking)
        .await
        .expect("the turn is not held up");
    let body = reply(&state, &session_id).await;
    assert_eq!(
        message_external_links(&body),
        [github(&text, ISSUE, "app#7", "github-item")]
    );
}
