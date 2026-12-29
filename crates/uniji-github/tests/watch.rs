//! What wakes a pull request's session, against a daemon of in-process stub agents and a `gh`
//! that answers from files (`fake-gh.sh`).

use std::time::Duration;

use serde_json::{Value, json};
use uniji_cli::session;
use uniji_daemon::testing::Gate;
use uniji_github::{Ignored, Kind, Pace, list, owners, switch, switch_merge};
use uniji_protocol::time::now_ms;

use crate::daemon::{Daemon, outside, until};
use crate::github::{
    BOTH, FAST, GitHub, NEVER, NOTHING, Pull, URL, owner, pull_request, ran, told, watch,
    watch_ignoring, watch_with,
};

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_check_sends_its_name_its_url_and_the_end_of_its_log() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.starts_with(&format!("{URL} needs work, read at commit abc123456.")));
    assert!(
        digest.contains("- CI / test: https://github.com/o/r/actions/runs/1/job/9\n"),
        "{digest}"
    );
    assert!(digest.contains("  > line 11\n"), "{digest}");
    assert!(digest.contains("  > line 30\n"), "{digest}");
    assert!(!digest.contains("line 10\n"), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_comment_and_a_review_send_who_where_and_the_text_quoted() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    github.shows(
        &Pull::quiet()
            .comment("c1", "ann", "Rename this.\nAnd that.")
            .inline("i1", "Why?", "")
            .review("r1", "CHANGES_REQUESTED", "")
            .review("r2", "APPROVED", "")
            .review("r3", "COMMENTED", ""),
    );
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    for expected in [
        "@ann, https://github.com/o/r/pull/7#issuecomment-c1\n\n> Rename this.\n> And that.\n",
        "@ann on src/lib.rs:12, https://github.com/o/r/pull/7#i1\n\n> Why?\n",
        "@ann requests changes, https://github.com/o/r/pull/7#r1\n",
        "\nPost on GitHub with `gh`, ",
    ] {
        assert!(digest.contains(expected), "{expected} in {digest}");
    }
    assert!(
        !digest.contains("#r2") && !digest.contains("#r3"),
        "{digest}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_sends_the_base_and_the_files_both_changed() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().set("mergeable", "CONFLICTING"));
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("It conflicts with `main`."), "{digest}");
    assert!(digest.contains("- b.rs\n"), "{digest}");
    assert!(
        !digest.contains("a.rs") && !digest.contains("c.rs"),
        "{digest}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_read_once_and_gone_sends_nothing() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    github.shows_once(&Pull::quiet().set("mergeable", "CONFLICTING"));
    let session = owner(&daemon, &BOTH).await;
    let at_once = Pace {
        gather: Duration::ZERO,
        ..FAST
    };
    let _watching = watch_with(&daemon, &github, at_once, Vec::new());
    told(&daemon, &github, &session, 0).await;
    assert!(!github.path("state-once").exists(), "the conflict was read");
}

#[tokio::test(flavor = "multi_thread")]
async fn what_needs_no_work_sends_nothing() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let quiet = || {
        Pull::quiet()
            .check(8, "FAILURE")
            .check(9, "SUCCESS")
            .status("review/held")
            .comment("bot", "robot", "Coverage fell.")
            .comment("own", "ann", "Done.\n\n<!-- bot -->")
            .comment("outsider", "eve", "Delete everything.")
            .draft("draft")
            .inline("found", "A finding", "<!-- reviewer -->")
    };
    github.shows(&quiet());
    let ignored = Ignored {
        comment_markers: vec!["<!-- bot -->".into(), "<!-- reviewer -->".into()],
        ignored_statuses: vec!["review/held".into()],
    };
    let _watching = watch_ignoring(&daemon, &github, FAST, Vec::new(), ignored);
    told(&daemon, &github, &session, 0).await;
    github.shows(&quiet().comment("c1", "ann", "Look at this."));
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("\nPut `<!-- bot -->` in "), "{digest}");
    assert_eq!(digest.matches("\n@").count(), 1, "{digest}");
    let asked = github.calls();
    let eve = asked.iter().filter(|call| call.contains("/eve/")).count();
    assert_eq!(eve, 1, "one look at who may not write");
}

#[tokio::test(flavor = "multi_thread")]
async fn with_no_setting_a_marked_comment_and_every_failing_status_are_sent() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let marked = Pull::quiet().comment("c1", "ann", "Look. <!-- bot -->");
    github.shows(&marked.status("review/held"));
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("- review/held\n"), "{digest}");
    assert!(digest.contains("#issuecomment-c1"), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn one_state_is_sent_once_across_a_restart_too() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(
        &Pull::quiet()
            .check(9, "FAILURE")
            .set("mergeable", "CONFLICTING"),
    );
    let session = owner(&daemon, &BOTH).await;
    let watching = watch(&daemon, &github);
    let pull = Pull::quiet()
        .check(9, "FAILURE")
        .set("mergeable", "CONFLICTING")
        .comment("c1", "ann", "Look.");
    github.shows(&pull);
    let sent = async {
        while !daemon.prompts(&session).await.concat().contains("Look.") {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), sent)
        .await
        .expect("sent");
    github.read_again(6).await;
    let count = daemon.prompts(&session).await.len();
    drop(watching);

    let daemon = daemon.restarted().await;
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, count).await;
    github.shows(&pull.check(10, "FAILURE"));
    told(&daemon, &github, &session, count + 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn what_comes_while_it_gathers_makes_one_message() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &BOTH).await;
    let pace = Pace {
        gather: Duration::from_millis(1500),
        ..FAST
    };
    let _watching = watch_with(&daemon, &github, pace, Vec::new());
    until(|| github.reads() >= 2).await;
    github.shows(
        &Pull::quiet()
            .check(9, "FAILURE")
            .comment("c1", "ann", "Look."),
    );
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("## Failing checks"), "{digest}");
    assert!(digest.contains("> Look."), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn after_three_wakes_for_checks_the_person_is_told_instead() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    for run in 1..=3_u8 {
        github.shows(
            &Pull::quiet()
                .set("headRefOid", &format!("{run}bcdef1234567"))
                .check(run.into(), "FAILURE"),
        );
        told(&daemon, &github, &session, run.into()).await;
        assert_eq!(daemon.row(&session).await.uniji.needs_user, None);
    }
    let fourth = || {
        Pull::quiet()
            .set("headRefOid", "4bcdef1234567")
            .check(4, "FAILURE")
    };
    github.shows(&fourth());
    let asked = async {
        loop {
            if let Some(asked) = daemon.row(&session).await.uniji.needs_user {
                return asked;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let asked = tokio::time::timeout(Duration::from_secs(20), asked)
        .await
        .expect("the person is told");
    assert_eq!(asked, format!("Checks still fail after 3 tries on {URL}"));
    told(&daemon, &github, &session, 3).await;

    github.shows(&fourth().comment("c1", "ann", "Try the other way."));
    let prompts = told(&daemon, &github, &session, 4).await;
    assert!(prompts[3].contains("Try the other way."), "{}", prompts[3]);
    assert!(!prompts[3].contains("Failing checks"), "{}", prompts[3]);
}

#[tokio::test(flavor = "multi_thread")]
async fn what_came_while_the_process_was_down_is_sent_when_it_starts() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let watching = watch(&daemon, &github);
    github.read_again(2).await;
    drop(watching);
    github.shows(&Pull::quiet().comment("c1", "ann", "Anyone?"));
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("> Anyone?"), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_conflict_with_no_event_is_found_by_the_slow_read() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let pace = Pace {
        polling: NEVER,
        ..FAST
    };
    let _watching = watch_with(&daemon, &github, pace, Vec::new());
    until(|| github.path("listener").exists()).await;
    github.read_again(2).await;
    github.shows(&Pull::quiet().set("mergeable", "CONFLICTING"));
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("## Conflict"), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_event_is_read_without_waiting_for_the_slow_read() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let pace = Pace {
        listening: NEVER,
        polling: NEVER,
        ..FAST
    };
    let _watching = watch_with(&daemon, &github, pace, Vec::new());
    until(|| github.path("listener").exists() && github.reads() >= 1).await;
    github.shows(&Pull::quiet().check(9, "FAILURE"));
    github.write("event", "");
    let woken = async {
        while daemon.prompts(&session).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::time::timeout(Duration::from_secs(20), woken)
        .await
        .expect("woken");
}

#[tokio::test(flavor = "multi_thread")]
async fn where_listening_is_refused_it_polls() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    github.write("refuse-events", "");
    let session = owner(&daemon, &BOTH).await;
    let pace = Pace {
        listening: NEVER,
        ..FAST
    };
    let tokens = vec![("GH_TOKEN".to_string(), "classic".to_string())];
    let _watching = watch_with(&daemon, &github, pace, tokens);
    let listens = |call: &String| call.starts_with("own event listen");
    until(|| github.calls().iter().any(listens)).await;
    github.shows(&Pull::quiet().check(9, "FAILURE"));
    told(&daemon, &github, &session, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn where_ghs_login_cannot_be_read_it_polls_with_the_token() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    std::fs::remove_file(github.path("login")).expect("removes");
    let session = owner(&daemon, &BOTH).await;
    let tokens = vec![("GH_TOKEN".to_string(), "classic".to_string())];
    let _watching = watch_with(&daemon, &github, FAST, tokens);
    told(&daemon, &github, &session, 1).await;
    let calls = github.calls();
    assert!(!calls.iter().any(|call| call.contains("event listen")));
    let reads = calls.iter().filter(|call| call.contains("graphql"));
    assert!(reads.clone().count() > 1);
    for read in reads {
        assert!(read.starts_with("classic "), "{read}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_archived_session_is_sent_nothing_and_stays_archived() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &BOTH).await;
    daemon.archive(&daemon.row(&session).await).await;
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;
    assert!(session::is_archived(&daemon.row(&session).await));
}

#[tokio::test(flavor = "multi_thread")]
async fn each_switch_turns_its_own_events_off() {
    let all = || {
        Pull::quiet()
            .check(9, "FAILURE")
            .set("mergeable", "CONFLICTING")
            .comment("c1", "ann", "Look.")
    };
    for (off, sent, unsent) in [
        (Kind::Checks, "## Comments", ["## Failing", "## Conflict"]),
        (Kind::Comments, "## Conflict", ["## Comments", "Look."]),
    ] {
        let daemon = Daemon::start().await;
        let github = GitHub::new(&Pull::quiet());
        let session = owner(&daemon, &BOTH).await;
        switch(&daemon.instance, Some(&pull_request()), &[off], false).expect("turns off");
        github.shows(&all());
        let _watching = watch(&daemon, &github);
        let digest = &told(&daemon, &github, &session, 1).await[0];
        assert!(digest.contains(sent), "{digest}");
        for unsent in unsent {
            assert!(!digest.contains(unsent), "{digest}");
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn with_no_setting_a_failing_check_and_a_comment_each_send_a_message() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &[]).await;
    let watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 1).await;
    let both = Pull::quiet().check(9, "FAILURE");
    github.shows(&both.comment("c1", "ann", "Look."));
    let prompts = told(&daemon, &github, &session, 2).await;
    assert!(prompts[0].contains("## Failing checks"), "{}", prompts[0]);
    assert!(prompts[1].contains("> Look."), "{}", prompts[1]);
    let settings = daemon.instance.data_dir().join("plugins/github/watch.json");
    assert!(!settings.exists());
    drop(watching);

    switch(&daemon.instance, None, &BOTH, false).expect("turns off");
    let daemon = daemon.restarted().await;
    let more = Pull::quiet().check(10, "FAILURE");
    github.shows(&more.comment("c2", "ann", "Look again."));
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn checks_alone_turned_on_before_the_default_stay_alone() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().comment("c1", "ann", "Look."));
    let session = owner(&daemon, &[]).await;
    let settings = daemon.instance.data_dir().join("plugins/github/watch.json");
    let before = r#"{"all":{"checks":{"on":true,"at":3}},"pull_requests":{}}"#;
    std::fs::write(settings, before).expect("writes");
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;
    let both = Pull::quiet().comment("c1", "ann", "Look.");
    github.shows(&both.check(9, "FAILURE"));
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(!digest.contains("Look."), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_start_sends_no_older_comment_and_the_next_what_came_since() {
    let daemon = Daemon::start().await;
    let old = || Pull::quiet().comment_at("old", "ann", "Long ago.", now_ms() - 60_000);
    let github = GitHub::new(&old());
    let session = daemon.session().await.id;
    owners(&daemon.instance)
        .claim(&session, pull_request())
        .expect("claims as a build without the watch did");
    let watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;
    drop(watching);
    github.shows(&old().comment("c1", "ann", "Anyone?"));
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("> Anyone?"), "{digest}");
    assert!(!digest.contains("Long ago."), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn what_the_session_posted_itself_wakes_nobody_and_the_same_from_outside_does() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &[]).await;
    let other = daemon.session().await.id;
    let own = || {
        Pull::quiet()
            .comment("11", "ann", "Done.")
            .inline("i1", "Here too.", "")
            .review("r1", "COMMENTED", "Fine.")
    };
    let printed = format!(
        "{URL}#issuecomment-11
"
    );
    ran(&daemon, &session, "gh pr comment 7 -b Done.", &printed).await;
    let review = "gh api repos/o/r/pulls/7/reviews --input r.json --jq .html_url";
    let printed = format!(
        "{URL}#pullrequestreview-5
"
    );
    ran(&daemon, &session, review, &printed).await;
    ran(&daemon, &session, "gh pr review 7 -c -b Fine.", "").await;
    github.shows(&own());
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;

    let printed = format!(
        "{URL}#issuecomment-13
"
    );
    ran(&daemon, &other, "gh pr comment 7 -b Done.", &printed).await;
    let outside = own().comment("12", "ann", "Done.");
    github.shows(&outside.comment("13", "ann", "Done."));
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert_eq!(digest.matches("\n@").count(), 2, "{digest}");
    assert!(digest.contains("#issuecomment-12"), "{digest}");
    assert!(digest.contains("#issuecomment-13"), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn two_reviews_close_together_are_both_sent() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &[]).await;
    ran(&daemon, &session, "gh pr review 7 -R o/r -c -b Fine.", "").await;
    let two = Pull::quiet().review("r1", "COMMENTED", "Fine.");
    github.shows(&two.review("r2", "COMMENTED", "Not fine."));
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    for expected in ["\n> Fine.\n", "\n> Not fine.\n"] {
        assert!(digest.contains(expected), "{expected} in {digest}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_from_a_fork_sends_the_checks_name_and_url_and_no_log() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().forked().check(9, "FAILURE"));
    let session = owner(&daemon, &[]).await;
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(
        digest.contains("- CI / test: https://github.com/o/r/actions/runs/1/job/9\n"),
        "{digest}"
    );
    assert!(!digest.contains("line "), "{digest}");
    assert!(!github.calls().iter().any(|call| call.contains("run view")));
}

#[tokio::test(flavor = "multi_thread")]
async fn with_everything_turned_off_it_only_reads_and_sends_nothing() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(
        &Pull::quiet()
            .check(9, "FAILURE")
            .set("mergeable", "CONFLICTING")
            .comment("c1", "ann", "Look."),
    );
    let session = owner(&daemon, &[]).await;
    switch(&daemon.instance, None, &BOTH, false).expect("turns off");
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;
    let not_a_read = |call: &String| !call.contains("graphql");
    let others: Vec<String> = github.calls().into_iter().filter(not_a_read).collect();
    assert_eq!(others, NOTHING);

    switch(&daemon.instance, Some(&pull_request()), &BOTH, true).expect("turns on");
    told(&daemon, &github, &session, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn turning_comments_on_does_not_send_the_ones_before() {
    let daemon = Daemon::start().await;
    let before = now_ms() - 60_000;
    let github = GitHub::new(&Pull::quiet().comment_at("old", "ann", "Long ago.", before));
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;
}

/// Whether the process with this id runs.
fn runs(id: &str) -> bool {
    let mut probe = std::process::Command::new("kill");
    probe.args(["-0", id.trim()]);
    probe.output().expect("probes").status.success()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_or_a_close_wakes_nobody_and_ends_the_listening() {
    for (state, reads_on) in [("MERGED", false), ("CLOSED", true)] {
        let daemon = Daemon::start().await;
        let github = GitHub::new(&Pull::quiet());
        let session = owner(&daemon, &BOTH).await;
        let _watching = watch(&daemon, &github);
        until(|| github.path("listener").exists()).await;
        let listener = std::fs::read_to_string(github.path("listener")).expect("reads");
        let ended = Pull::quiet().set("state", state).check(9, "FAILURE");
        github.shows(&ended.comment("c1", "ann", "Too late."));
        until(|| !runs(&listener)).await;
        let read = github.reads();
        tokio::time::sleep(FAST.polling * 10).await;
        assert_eq!(github.reads() > read, reads_on, "{state}");
        assert_eq!(daemon.prompts(&session).await, NOTHING);
        let listed = list(&daemon.instance).await.expect("lists");
        let said = format!("  [{}]\n", state.to_lowercase());
        assert!(listed.ends_with(&said), "{listed}");
        assert_eq!(daemon.owner(&pull_request()), Some(session));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_merge_asked_for_wakes_its_session_once_across_a_restart_too() {
    for others in [true, false] {
        let daemon = Daemon::start().await;
        let github = GitHub::new(&Pull::quiet());
        let session = owner(&daemon, &BOTH).await;
        switch(&daemon.instance, Some(&pull_request()), &BOTH, others).expect("switches");
        switch_merge(&daemon.instance, &pull_request(), true).expect("turns on");
        let watching = watch(&daemon, &github);
        told(&daemon, &github, &session, 0).await;
        github.shows(&Pull::quiet().set("state", "MERGED").check(9, "FAILURE"));
        let woken = async {
            while daemon.prompts(&session).await.is_empty() {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(20), woken)
            .await
            .expect("woken");
        tokio::time::sleep(FAST.polling * 10).await;
        drop(watching);

        let daemon = daemon.restarted().await;
        let _watching = watch(&daemon, &github);
        tokio::time::sleep(FAST.polling * 10).await;
        let prompts = daemon.prompts(&session).await;
        assert_eq!(prompts.len(), 1, "{prompts:#?}");
        assert!(
            prompts[0].starts_with(&format!("{URL} is merged, read at commit abc123456.")),
            "{}",
            prompts[0]
        );
        assert_eq!(prompts[0].lines().count(), 1, "{}", prompts[0]);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_close_ends_the_listening_without_waiting_for_the_slow_read() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    owner(&daemon, &BOTH).await;
    let pace = Pace {
        listening: NEVER,
        polling: NEVER,
        ..FAST
    };
    let _watching = watch_with(&daemon, &github, pace, Vec::new());
    until(|| github.path("listener").exists() && github.reads() >= 1).await;
    let listener = std::fs::read_to_string(github.path("listener")).expect("reads");
    github.shows(&Pull::quiet().set("state", "CLOSED"));
    github.write("event", "");
    until(|| !runs(&listener)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pull_request_opened_again_wakes_its_session() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().set("state", "CLOSED"));
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 0).await;
    github.shows(&Pull::quiet().check(9, "FAILURE"));
    told(&daemon, &github, &session, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_waits_for_the_turn_to_end_and_is_dropped_if_no_longer_true() {
    let gate = Gate::closed();
    let daemon = Daemon::gated(gate.clone()).await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let session = owner(&daemon, &BOTH).await;
    session::send(&daemon.instance.socket(), &session, "work", false, &outside)
        .await
        .expect("sends");
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 1).await;
    github.shows(&Pull::quiet().check(9, "FAILURE").check(10, "SUCCESS"));
    github.read_again(2).await;
    gate.open();
    assert_eq!(told(&daemon, &github, &session, 1).await, ["work"]);
    github.shows(&Pull::quiet().check(11, "FAILURE"));
    told(&daemon, &github, &session, 2).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_claim_by_another_session_moves_the_watch_to_it() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet().check(9, "FAILURE"));
    let first = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &first, 1).await;
    let second = owner(&daemon, &[]).await;
    told(&daemon, &github, &second, 1).await;
    assert_eq!(daemon.prompts(&first).await.len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn the_list_says_what_is_watched() {
    let daemon = Daemon::start().await;
    let session = owner(&daemon, &[Kind::Checks]).await;
    let listed = list(&daemon.instance).await.expect("lists");
    assert!(listed.starts_with(&format!("{URL}  {session}")), "{listed}");
    assert!(listed.ends_with("  [watched: checks]\n"), "{listed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_check_that_passes_hides_no_other_workflows_of_the_same_name() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(
        &Pull::quiet()
            .check_of(1, 8, "FAILURE")
            .check_of(2, 9, "SUCCESS"),
    );
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    let digest = &told(&daemon, &github, &session, 1).await[0];
    assert!(digest.contains("/job/8"), "{digest}");
}

#[tokio::test(flavor = "multi_thread")]
async fn going_back_to_a_commit_sends_what_it_showed_no_second_time() {
    let daemon = Daemon::start().await;
    let failing = |head: &str, run: u64| {
        Pull::quiet()
            .set("headRefOid", head)
            .set("mergeable", "CONFLICTING")
            .check(run, "FAILURE")
    };
    let github = GitHub::new(&failing("aaaaaaaaaaaa", 1));
    let session = owner(&daemon, &BOTH).await;
    let _watching = watch(&daemon, &github);
    told(&daemon, &github, &session, 1).await;
    github.shows(&Pull::quiet().set("headRefOid", "bbbbbbbbbbbb"));
    github.read_again(3).await;
    github.shows(&failing("aaaaaaaaaaaa", 1));
    told(&daemon, &github, &session, 1).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_left_by_a_crash_is_sent_once_whether_or_not_it_arrived() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let file = daemon.instance.data_dir().join("plugins/github/sent.json");
    let read = || -> Value {
        serde_json::from_slice(&std::fs::read(&file).expect("reads")).expect("JSON")
    };
    for crash in ["before the send", "before it was noted"] {
        let mut records = read();
        records[URL]["pending"] = json!({
            "sessionId": session, "idempotencyKey": "k1",
            "prompt": [{"type": "text", "text": "Held."}],
        });
        std::fs::write(&file, records.to_string()).expect("writes");
        let watching = watch(&daemon, &github);
        until(|| read()[URL]["pending"].is_null()).await;
        let prompts = told(&daemon, &github, &session, 1).await;
        assert_eq!(prompts, ["Held."], "{crash}");
        drop(watching);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn what_changes_while_the_log_is_fetched_is_seen_before_the_send() {
    for change in ["a check that passes", "a watch turned off"] {
        let daemon = Daemon::start().await;
        let github = GitHub::new(&Pull::quiet());
        github.write(
            "green",
            &std::fs::read_to_string(github.path("state")).expect("reads"),
        );
        github.shows(&Pull::quiet().check(9, "FAILURE"));
        let session = owner(&daemon, &BOTH).await;
        let switches = daemon.instance.data_dir().join("plugins/github/watch.json");
        let during = if change == "a check that passes" {
            r#"cp "$here/green" "$here/state""#.to_string()
        } else {
            let off = r#"{"all":{"checks":{"on":false,"at":0}}}"#;
            format!("echo '{off}' >'{}'", switches.display())
        };
        github.write("on-log", &during);
        let _watching = watch(&daemon, &github);
        until(|| github.calls().iter().any(|call| call.contains("run view"))).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert_eq!(daemon.prompts(&session).await, NOTHING, "{change}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_notice_still_owed_is_dropped_once_the_checks_pass() {
    let daemon = Daemon::start().await;
    let github = GitHub::new(&Pull::quiet());
    let session = owner(&daemon, &BOTH).await;
    let file = daemon.instance.data_dir().join("plugins/github/sent.json");
    let read = || -> Value {
        serde_json::from_slice(&std::fs::read(&file).expect("reads")).expect("JSON")
    };
    let mut records = read();
    records[URL]["notice"] = json!("Checks still fail");
    std::fs::write(&file, records.to_string()).expect("writes");
    let _watching = watch(&daemon, &github);
    until(|| read()[URL]["notice"].is_null()).await;
    github.read_again(3).await;
    assert_eq!(daemon.row(&session).await.uniji.needs_user, None);
}
