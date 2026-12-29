//! What a session's row shows of its pull requests, and what their controls do, against a daemon
//! of in-process stub agents and a fake `gh`.

use std::time::Duration;

use serde_json::{Value, json};
use uniji_cli::session::{self, Which};
use uniji_daemon::testing::Gate;
use uniji_github::{Pace, PullRequest, claim, follow, owners, switch};
use uniji_plugins::wire::{CONTROL_REFUSED, SessionItem, UNKNOWN_CONTROL};
use uniji_protocol::time::now_ms;

use crate::daemon::{Daemon, outside, until};
use crate::github::{
    BOTH, FAST, GitHub, NEVER, NOTHING, Pull, URL, Watching, owner, pull_request, told, watch,
    watch_with,
};

const TEN_MINUTES: u64 = 600_000;

/// The plugin's whole process: its watch and its connection.
struct Plugin {
    _watching: Watching,
    _following: Watching,
}

fn plugin(daemon: &Daemon, github: &GitHub) -> Plugin {
    let instance = daemon.instance.clone();
    let following = async move {
        let ended = follow(&instance, None, FAST.look).await;
        eprintln!("the connection ended: {ended:?}");
    };
    Plugin {
        _watching: watch(daemon, github),
        _following: Watching(tokio::spawn(following)),
    }
}

/// The items of `session` once `holds` is true of them.
async fn once(
    daemon: &Daemon,
    session: &str,
    holds: impl Fn(&[SessionItem]) -> bool,
) -> Vec<SessionItem> {
    let mut last = Vec::new();
    let reached = async {
        loop {
            last = daemon.items(session).await;
            if holds(&last) {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
    assert!(reached.is_ok(), "{last:#?}");
    last
}

/// The session's one item once it is in the state `word` says.
async fn stands(daemon: &Daemon, session: &str, word: &str) -> SessionItem {
    let is_it = |items: &[SessionItem]| items.len() == 1 && items[0].item.state.word == word;
    once(daemon, session, is_it).await.remove(0)
}

fn json_of(item: &SessionItem) -> Value {
    serde_json::to_value(item).expect("JSON")
}

fn switched(item: &SessionItem) -> Vec<(String, bool)> {
    let controls = item.item.controls.iter();
    controls
        .filter_map(|control| Some((control.id.clone(), control.value.as_ref()?.as_bool()?)))
        .collect()
}

fn offers_to_send(item: &SessionItem) -> bool {
    let mut controls = item.item.controls.iter();
    controls.any(|control| control.id == "send")
}

/// Another pull request, which the fake GitHub shows as it does the first.
fn other() -> PullRequest {
    "https://github.com/o/r/pull/8".parse().expect("reads")
}

async fn owns(daemon: &Daemon, session: &str, pull_request: PullRequest) {
    let which = Which::Id(session.to_string());
    claim(&daemon.instance, pull_request, &which, &outside)
        .await
        .expect("claims");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_is_on_its_sessions_row_with_its_state_facts_and_controls() {
    let daemon = Daemon::start().await;
    let pull = Pull::quiet()
        .check(9, "FAILURE")
        .check_of(2, 10, "SUCCESS")
        .set("title", "Carry\n\u{1b}minutes");
    let github = GitHub::new(&pull);
    let session = owner(&daemon, &[]).await;
    let before = now_ms();
    let _plugin = plugin(&daemon, &github);
    let item = json_of(&stands(&daemon, &session, "checks failing").await);
    let (read_at, changed_at) = (&item["read_at"], &item["state"]["changed_at"]);
    assert!(read_at.as_u64().expect("a time") >= before);
    assert!(changed_at.as_u64().expect("a time") >= before);
    let expected = json!({
        "plugin": "github", "id": URL, "kind": "change_request", "name": "Pull request",
        "label": "r #7", "url": URL,
        "state": {"word": "checks failing", "mark": "failed", "urgency": "blocked",
            "changed_at": changed_at},
        "facts": [
            {"label": "Title", "value": "Carry \\x1bminutes"},
            {"label": "Checks", "value": "1 failed, 1 passed: CI / test"},
            {"label": "Review", "value": "None yet"},
        ],
        "read_at": read_at, "holds_for": TEN_MINUTES,
        "controls": [
            {"id": "failures", "type": "switch", "label": "Failing checks and conflicts",
                "group": "Wake this session for", "value": true},
            {"id": "comments", "type": "switch", "label": "Comments",
                "group": "Wake this session for", "value": true},
            {"id": "send", "type": "button", "label": "Send the failure to the session"},
        ],
    });
    assert_eq!(item, expected);
}

#[tokio::test(flavor = "multi_thread")]
async fn texts_past_the_limits_are_cut_and_the_publication_is_taken() {
    let daemon = Daemon::start().await;
    let long = "é".repeat(500);
    let github = GitHub::new(&Pull::quiet().set("title", &long).status(&long));
    let session = owner(&daemon, &[]).await;
    let _plugin = plugin(&daemon, &github);
    let item = stands(&daemon, &session, "checks failing").await.item;
    for fact in &item.facts[..2] {
        assert_eq!(fact.value.chars().count(), 200, "{}", fact.label);
        assert!(fact.value.ends_with('…'), "{}", fact.value);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_that_wakes_nobody_is_read_and_followed() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "SUCCESS"));
    let session = owner(&daemon, &[]).await;
    switch(&daemon.instance, None, &BOTH, false).expect("turns off");
    let _plugin = plugin(&daemon, &github);
    let ready = stands(&daemon, &session, "ready to merge").await;
    let off = |id: &str| (id.to_string(), false);
    assert_eq!(switched(&ready), [off("failures"), off("comments")]);
    assert!(!offers_to_send(&ready));
    let failing = Pull::quiet().check(9, "FAILURE");
    github.shows(&failing.comment("c1", "ann", "Look."));
    stands(&daemon, &session, "checks failing").await;
    told(&daemon, &github, &session, 0).await;
    let not_a_read = |call: &String| !call.contains("graphql");
    let others: Vec<String> = github.calls().into_iter().filter(not_a_read).collect();
    assert_eq!(others, NOTHING);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_read_that_fails_renews_nothing() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &[]).await;
    let _plugin = plugin(&daemon, &github);
    let first = stands(&daemon, &session, "open").await.item.read_at;
    let renewed = |items: &[SessionItem]| items.iter().any(|item| item.item.read_at > first);
    once(&daemon, &session, renewed).await;
    github.write("state", "{}");
    github.read_again(2).await;
    tokio::time::sleep(FAST.look * 5).await;
    let held = daemon.items(&session).await;
    github.read_again(4).await;
    tokio::time::sleep(FAST.look * 5).await;
    assert_eq!(daemon.items(&session).await, held);
    assert_eq!(held.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_and_a_close_stay_across_a_restart_until_the_session_owns_another() {
    for state in ["merged", "closed"] {
        let daemon = Daemon::start().await;
        let ended = Pull::quiet().set("state", &state.to_uppercase());
        let github = GitHub::new(&ended.set("closedAt", "2026-12-28T10:00:00Z"));
        let session = owner(&daemon, &[]).await;
        let running = plugin(&daemon, &github);
        let shown = stands(&daemon, &session, state).await.item;
        assert_eq!(shown.state.changed_at, 1_798_452_000_000);
        assert_eq!(shown.controls, []);
        assert_eq!(shown.holds_for > TEN_MINUTES, state == "merged");
        drop(running);
        once(&daemon, &session, <[SessionItem]>::is_empty).await;

        github.write("state", "{}");
        let daemon = daemon.restarted().await;
        let _running = plugin(&daemon, &github);
        let kept = stands(&daemon, &session, state).await.item;
        assert_eq!(kept.state, shown.state);

        owns(&daemon, &session, other()).await;
        until(|| daemon.owner(&pull_request()).is_none()).await;
        github.shows(&Pull::quiet());
        let is_other = |items: &[SessionItem]| items.len() == 1 && items[0].item.id != URL;
        once(&daemon, &session, is_other).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn of_several_that_ended_the_last_stays() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &[]).await;
    owns(&daemon, &session, other()).await;
    let _plugin = plugin(&daemon, &github);
    once(&daemon, &session, |items| items.len() == 2).await;
    github.shows(&Pull::quiet().set("state", "MERGED"));
    stands(&daemon, &session, "merged").await;
    tokio::time::sleep(FAST.look * 10).await;
    stands(&daemon, &session, "merged").await;
    assert_eq!(owners(&daemon.instance).all().expect("reads").len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn archiving_the_session_takes_a_merged_pull_request_off_its_row() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().set("state", "MERGED"));
    let session = owner(&daemon, &[]).await;
    let _plugin = plugin(&daemon, &github);
    stands(&daemon, &session, "merged").await;
    daemon.archive(&daemon.row(&session).await).await;
    once(&daemon, &session, <[SessionItem]>::is_empty).await;
    assert_eq!(daemon.owner(&pull_request()), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_switch_changes_the_settings_and_the_item_published_next() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &[]).await;
    let _plugin = plugin(&daemon, &github);
    stands(&daemon, &session, "open").await;
    let file = daemon.instance.data_dir().join("plugins/github/watch.json");
    let own = |member: &str| -> Value {
        let settings = std::fs::read(&file).expect("reads");
        let settings: Value = serde_json::from_slice(&settings).expect("JSON");
        settings["pull_requests"][URL][member]["on"].clone()
    };
    for (control, member, at) in [("failures", "checks", 0), ("comments", "comments", 1)] {
        for value in [false, true] {
            daemon
                .uses(&session, URL, control, Some(value))
                .await
                .expect("is taken");
            assert_eq!(own(member), json!(value), "{control}");
            let mut expected = [true, true];
            expected[at] = value;
            let follows = |items: &[SessionItem]| {
                let values: Vec<bool> = switched(&items[0]).into_iter().map(|(_, on)| on).collect();
                values == expected
            };
            once(&daemon, &session, follows).await;
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_button_sends_the_failure_once_whatever_the_switches_say() {
    for on in [true, false] {
        let daemon = Daemon::start().await;
        let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
        let session = owner(&daemon, &[]).await;
        if !on {
            switch(&daemon.instance, None, &BOTH, false).expect("turns off");
        }
        let _plugin = plugin(&daemon, &github);
        stands(&daemon, &session, "checks failing").await;
        let already = usize::from(on);
        told(&daemon, &github, &session, already).await;
        daemon
            .uses(&session, URL, "send", None)
            .await
            .expect("is taken");
        let prompts = told(&daemon, &github, &session, already + 1).await;
        assert!(prompts[already].contains("CI / test"), "{prompts:?}");
        assert!(prompts[already].contains("> line 30"), "{prompts:?}");
        let writes = ["comment", "-X", "--method", "merge", "rerun"];
        for call in github.calls() {
            let is_write = |word: &str| call.split(' ').any(|said| said == word);
            assert!(!writes.into_iter().any(is_write), "{call}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_press_right_after_a_message_went_sends_another_at_once() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &[]).await;
    switch(&daemon.instance, None, &BOTH, false).expect("turns off");
    let pace = Pace {
        look: Duration::from_millis(1500),
        gather: NEVER,
        listening: NEVER,
        polling: NEVER,
        ..FAST
    };
    let _watching = watch_with(&daemon, &github, pace, Vec::new());
    let instance = daemon.instance.clone();
    let _following = Watching(tokio::spawn(async move {
        let _ = follow(&instance, None, FAST.look).await;
    }));
    stands(&daemon, &session, "checks failing").await;
    let file = daemon.instance.data_dir().join("plugins/github/sent.json");
    let settled = || {
        let held = std::fs::read(&file).expect("reads");
        let held: Value = serde_json::from_slice(&held).expect("JSON");
        held[URL]["asked"].is_null() && held[URL]["pending"].is_null()
    };
    for sent in 1..=2 {
        daemon
            .uses(&session, URL, "send", None)
            .await
            .expect("is taken");
        until(settled).await;
        assert_eq!(daemon.prompts(&session).await.len(), sent);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_press_goes_past_the_cap_on_wakes_and_starts_the_count_again() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &[]).await;
    let running = plugin(&daemon, &github);
    told(&daemon, &github, &session, 1).await;
    drop(running);
    let file = daemon.instance.data_dir().join("plugins/github/sent.json");
    let read = || -> Value {
        serde_json::from_slice(&std::fs::read(&file).expect("reads")).expect("JSON")
    };
    let mut records = read();
    records[URL]["wakes"] = json!(3);
    std::fs::write(&file, records.to_string()).expect("writes");
    let _plugin = plugin(&daemon, &github);
    stands(&daemon, &session, "checks failing").await;
    daemon
        .uses(&session, URL, "send", None)
        .await
        .expect("is taken");
    told(&daemon, &github, &session, 2).await;
    assert_eq!(read()[URL]["wakes"], 0);
    assert_eq!(daemon.row(&session).await.uniji.needs_user, None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_press_during_a_turn_is_answered_at_once_and_sent_after_it() {
    let gate = Gate::closed();
    let daemon = Daemon::gated(gate.clone()).await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &[]).await;
    switch(&daemon.instance, None, &BOTH, false).expect("turns off");
    session::send(&daemon.instance.socket(), &session, "work", false, &outside)
        .await
        .expect("sends");
    let running = plugin(&daemon, &github);
    stands(&daemon, &session, "checks failing").await;
    for _ in 0..2 {
        let used = daemon.uses(&session, URL, "send", None);
        let used = tokio::time::timeout(Duration::from_secs(5), used).await;
        used.expect("answered").expect("is taken");
    }
    told(&daemon, &github, &session, 1).await;
    drop(running);
    let _running = plugin(&daemon, &github);
    gate.open();
    told(&daemon, &github, &session, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_control_that_no_longer_applies_is_refused_in_a_sentence() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &[]).await;
    let _watching = watch(&daemon, &github);
    let states = daemon
        .instance
        .data_dir()
        .join("plugins/github/states.json");
    let kept = |text: &str| std::fs::read_to_string(&states).is_ok_and(|held| held.contains(text));
    until(|| kept("checks_failing")).await;
    let instance = daemon.instance.clone();
    let _following = Watching(tokio::spawn(async move {
        let once_an_hour = Duration::from_secs(3600);
        let _ = follow(&instance, None, once_an_hour).await;
    }));
    let refusal = async |control: &str, value: Option<bool>| {
        let refused = daemon.uses(&session, URL, control, value).await;
        let refused = refused.expect_err("refused");
        (refused.code, refused.message)
    };

    assert!(offers_to_send(
        &stands(&daemon, &session, "checks failing").await
    ));
    github.shows(&Pull::quiet());
    until(|| !kept("checks_failing")).await;
    let said = "No check fails any more.".to_string();
    assert_eq!(refusal("send", None).await, (CONTROL_REFUSED, said));

    stands(&daemon, &session, "open").await;
    owners(&daemon.instance)
        .release(&pull_request())
        .expect("releases");
    let said = "This session no longer owns the pull request.".to_string();
    let refused = refusal("failures", Some(false)).await;
    assert_eq!(refused, (CONTROL_REFUSED, said));
    once(&daemon, &session, <[SessionItem]>::is_empty).await;
    assert_eq!(refusal("comments", Some(false)).await.0, UNKNOWN_CONTROL);
}
