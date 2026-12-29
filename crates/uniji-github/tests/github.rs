//! The fake GitHub the watch reads, and a session that owns a pull request on it.

use std::path::{Path, PathBuf};
use std::time::Duration;

use serde_json::{Value, json};
use uniji_cli::session;
use uniji_github::{Ignored, Kind, Pace, PullRequest, Watch, claim, record, switch};
use uniji_protocol::time::{now_ms, rfc3339_from_millis};

use crate::daemon::{Daemon, outside, until};

pub(crate) const URL: &str = "https://github.com/o/r/pull/7";
pub(crate) const BOTH: [Kind; 2] = [Kind::Checks, Kind::Comments];
/// GitHub's times are whole seconds, and one of the second the watch began in counts as before it.
pub(crate) const LATER_MS: u64 = 2_000;
pub(crate) const NOTHING: [&str; 0] = [];
pub(crate) const NEVER: Duration = Duration::from_secs(3600);
pub(crate) const FAST: Pace = Pace {
    look: Duration::from_millis(20),
    gather: Duration::from_millis(100),
    listening: Duration::from_millis(60),
    polling: Duration::from_millis(60),
    busy: Duration::from_millis(20),
    retry: Duration::from_millis(50),
};

pub(crate) fn pull_request() -> PullRequest {
    URL.parse().expect("a pull request")
}

/// A pull request as GitHub's answer to the query holds it, with nothing to do.
pub(crate) struct Pull(Value);

impl Pull {
    pub(crate) fn quiet() -> Self {
        Self(json!({
            "title": "Carry minutes", "isDraft": false,
            "state": "OPEN", "mergeable": "MERGEABLE", "mergeStateStatus": "CLEAN",
            "reviewDecision": null, "latestOpinionatedReviews": {"nodes": []},
            "mergedAt": null, "closedAt": null,
            "baseRefName": "main", "headRefOid": "abc1234567890", "isCrossRepository": false,
            "commits": {"nodes": [{"commit": {"statusCheckRollup": {"contexts": {"nodes": []}}}}]},
            "comments": {"nodes": []}, "reviews": {"nodes": []}, "reviewThreads": {"nodes": []},
        }))
    }

    pub(crate) fn forked(mut self) -> Self {
        self.0["isCrossRepository"] = true.into();
        self
    }

    pub(crate) fn set(mut self, member: &str, value: &str) -> Self {
        self.0[member] = value.into();
        self
    }

    pub(crate) fn push(mut self, at: &str, node: Value) -> Self {
        let nodes = self.0.pointer_mut(at).and_then(Value::as_array_mut);
        nodes.expect("nodes").push(node);
        self
    }

    pub(crate) fn check(self, id: u64, conclusion: &str) -> Self {
        self.check_of(1, id, conclusion)
    }

    /// A run of the job `test` in the workflow with this id, each of which is named `CI`.
    pub(crate) fn check_of(self, workflow: u64, id: u64, conclusion: &str) -> Self {
        self.push(
            "/commits/nodes/0/commit/statusCheckRollup/contexts/nodes",
            json!({
                "__typename": "CheckRun", "id": format!("run-{id}"), "databaseId": id,
                "name": "test",
                "conclusion": conclusion,
                "detailsUrl": format!("https://github.com/o/r/actions/runs/1/job/{id}"),
                "checkSuite": {"app": {"slug": "github-actions"},
                    "workflowRun": {"event": "pull_request",
                        "workflow": {"databaseId": workflow, "name": "CI"}}},
            }),
        )
    }

    pub(crate) fn status(self, context: &str) -> Self {
        self.push(
            "/commits/nodes/0/commit/statusCheckRollup/contexts/nodes",
            json!({"__typename": "StatusContext", "id": "s", "context": context,
                "state": "FAILURE", "targetUrl": null}),
        )
    }

    pub(crate) fn comment(self, id: &str, by: &str, body: &str) -> Self {
        self.comment_at(id, by, body, now_ms() + LATER_MS)
    }

    pub(crate) fn comment_at(self, id: &str, by: &str, body: &str, at: u64) -> Self {
        let kind = if by == "robot" { "Bot" } else { "User" };
        self.push(
            "/comments/nodes",
            json!({"id": id, "body": body, "createdAt": rfc3339_from_millis(at),
                "url": format!("{URL}#issuecomment-{id}"),
                "author": {"__typename": kind, "login": by}}),
        )
    }

    pub(crate) fn review(self, id: &str, state: &str, body: &str) -> Self {
        self.push(
            "/reviews/nodes",
            json!({"id": id, "state": state, "body": body, "url": format!("{URL}#{id}"),
                "submittedAt": rfc3339_from_millis(now_ms() + LATER_MS),
                "author": {"__typename": "User", "login": "ann"}}),
        )
    }

    /// An inline comment, in a review whose own text is `review`.
    pub(crate) fn inline(self, id: &str, body: &str, review: &str) -> Self {
        let at = rfc3339_from_millis(now_ms() + LATER_MS);
        self.inline_in(id, body, &json!({"id": "PRR_i", "url": format!("{URL}#pullrequestreview-5"), "body": review, "submittedAt": at}))
    }

    /// An inline comment of a review its author has not submitted.
    pub(crate) fn draft(self, id: &str) -> Self {
        self.inline_in(id, "A draft.", &json!({"id": "PRR_d", "url": format!("{URL}#pullrequestreview-6"), "body": "", "submittedAt": null}))
    }

    pub(crate) fn inline_in(self, id: &str, body: &str, review: &Value) -> Self {
        self.push(
            "/reviewThreads/nodes",
            json!({"comments": {"nodes": [{
                "id": id, "body": body, "createdAt": rfc3339_from_millis(now_ms() + LATER_MS),
                "url": format!("{URL}#{id}"), "path": "src/lib.rs", "line": 12,
                "author": {"__typename": "User", "login": "ann"},
                "pullRequestReview": review,
            }]}}),
        )
    }
}

/// The files the fake `gh` answers from.
pub(crate) struct GitHub {
    dir: tempfile::TempDir,
}

impl GitHub {
    pub(crate) fn new(pull: &Pull) -> Self {
        let dir = tempfile::tempdir().expect("a directory");
        let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fake-gh.sh");
        std::os::unix::fs::symlink(script, dir.path().join("gh")).expect("links");
        let github = Self { dir };
        github.shows(pull);
        for (name, answer) in [
            ("login", "a token\n"),
            (
                "access-ann",
                r#"{"permission":"write","user":{"type":"User"}}"#,
            ),
            (
                "access-eve",
                r#"{"permission":"read","user":{"type":"User"}}"#,
            ),
            ("ours", "a.rs\nb.rs\n"),
            ("theirs", "b.rs\nc.rs\n"),
        ] {
            github.write(name, answer);
        }
        let log: Vec<String> = (1..=30)
            .map(|at| format!("test\tRun\t2026-12-28T10:00:00.0000000Z line {at}"))
            .collect();
        github.write("log", &log.join("\n"));
        github
    }

    pub(crate) fn path(&self, name: &str) -> PathBuf {
        self.dir.path().join(name)
    }

    pub(crate) fn write(&self, name: &str, text: &str) {
        let staged = self.path("staged");
        std::fs::write(&staged, text).expect("writes");
        std::fs::rename(staged, self.path(name)).expect("renames");
    }

    pub(crate) fn shows(&self, pull: &Pull) {
        self.write("state", &answer(pull));
    }

    /// Answers the next read with `pull`, and those after it as before.
    pub(crate) fn shows_once(&self, pull: &Pull) {
        self.write("state-once", &answer(pull));
    }

    pub(crate) fn calls(&self) -> Vec<String> {
        let calls = std::fs::read_to_string(self.path("calls")).unwrap_or_default();
        calls.lines().map(str::to_string).collect()
    }

    pub(crate) fn reads(&self) -> usize {
        let calls = self.calls();
        calls.iter().filter(|call| call.contains("graphql")).count()
    }

    /// Resolves after `more` further reads.
    pub(crate) async fn read_again(&self, more: usize) {
        let read = self.reads();
        until(|| self.reads() >= read + more).await;
    }
}

fn answer(pull: &Pull) -> String {
    json!({"data": {"viewer": {"login": "ann"}, "repository": {"pullRequest": pull.0}}}).to_string()
}

/// A running watch, which ends when this is dropped.
pub(crate) struct Watching(pub(crate) tokio::task::JoinHandle<()>);

impl Drop for Watching {
    fn drop(&mut self) {
        self.0.abort();
    }
}

pub(crate) fn watch_with(
    daemon: &Daemon,
    github: &GitHub,
    pace: Pace,
    tokens: Vec<(String, String)>,
) -> Watching {
    watch_ignoring(daemon, github, pace, tokens, Ignored::default())
}

pub(crate) fn watch_ignoring(
    daemon: &Daemon,
    github: &GitHub,
    pace: Pace,
    tokens: Vec<(String, String)>,
    ignored: Ignored,
) -> Watching {
    let dir = daemon.instance.data_dir().join("plugins/github");
    let watch = Watch::new(&daemon.instance, &dir, ignored).with(&github.path("gh"), tokens, pace);
    Watching(tokio::spawn(watch.run()))
}

pub(crate) fn watch(daemon: &Daemon, github: &GitHub) -> Watching {
    watch_with(daemon, github, FAST, Vec::new())
}

/// A session that owns the pull request, with `kinds` turned on for it.
pub(crate) async fn owner(daemon: &Daemon, kinds: &[Kind]) -> String {
    let session = daemon.session().await.id;
    let which = session::Which::Id(session.clone());
    claim(&daemon.instance, pull_request(), &which, &outside)
        .await
        .expect("claims");
    if !kinds.is_empty() {
        switch(&daemon.instance, Some(&pull_request()), kinds, true).expect("turns on");
    }
    session
}

/// Has the hook read a shell call of `session`.
pub(crate) async fn ran(daemon: &Daemon, session: &str, command: &str, output: &str) {
    let call = json!({
        "hook_event_name": "PostToolUse", "agent": "claude", "session_id": session,
        "tool_use_id": "t1", "tool_name": "Bash", "tool_input": {"command": command},
        "tool_profile": {"name": "shell", "input": {"command": command},
            "result": {"output": output, "exit_code": 0}},
        "tool_result": {},
    });
    record(&daemon.instance, &call.to_string())
        .await
        .expect("records");
}

/// The prompts `session` took once it has `count`, and no more some reads later.
pub(crate) async fn told(
    daemon: &Daemon,
    github: &GitHub,
    session: &str,
    count: usize,
) -> Vec<String> {
    let reached = async {
        while daemon.prompts(session).await.len() < count {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let reached = tokio::time::timeout(Duration::from_secs(20), reached).await;
    assert!(
        reached.is_ok(),
        "not {count}: {:?}, calls {:#?}",
        daemon.prompts(session).await,
        github.calls()
    );
    github.read_again(6).await;
    let prompts = daemon.prompts(session).await;
    assert_eq!(prompts.len(), count, "{prompts:#?}");
    prompts
}
