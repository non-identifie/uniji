//! `_sh.uniji/session/diff` against a Paseo that answers `checkout.diff.get`.

use serde_json::{Value, json};
use uniji_paseo::testing::{FakePaseo, backend};
use uniji_protocol::envelope::{RpcError, error_code};
use uniji_protocol::session::SessionDiffRequest;
use uniji_server::backend::Backend;

const STATUS: &str = "checkout_status_request";
const DIFF: &str = "checkout.diff.get.request";

/// A worktree on `feature`, cut from `main`.
fn worktree() -> Value {
    json!({
        "cwd": "/tmp", "error": null, "isGit": true, "isPaseoOwnedWorktree": false,
        "repoRoot": "/work/app", "currentBranch": "feature", "isDirty": true,
        "baseRef": "main", "comparisonBaseRef": "refs/remotes/origin/main",
    })
}

fn with(mut status: Value, changes: &Value) -> Value {
    for (key, value) in changes.as_object().expect("an object") {
        status[key] = value.clone();
    }
    status
}

fn files(files: &Value) -> Value {
    json!({"cwd": "/tmp", "files": files, "error": null})
}

fn edited(path: &str, line: &str) -> Value {
    json!({
        "path": path, "isNew": false, "isDeleted": false, "additions": 1, "deletions": 1,
        "status": "ok",
        "hunks": [{"oldStart": 1, "oldCount": 2, "newStart": 1, "newCount": 2, "lines": [
            {"type": "header", "content": "@@ -1,2 +1,2 @@"},
            {"type": "context", "content": "same"},
            {"type": "remove", "content": "old"},
            {"type": "add", "content": line, "tokens": [{"text": line, "style": null}]},
        ]}],
    })
}

async fn paseo(status: Value, diff: Value) -> FakePaseo {
    let paseo = FakePaseo::start(None).await;
    paseo.answer(STATUS, status);
    paseo.answer(DIFF, diff);
    paseo
}

async fn asked(paseo: &FakePaseo, params: SessionDiffRequest) -> Result<Value, RpcError> {
    backend(paseo).await.expect("connects").diff(params).await
}

async fn diff(paseo: &FakePaseo) -> Result<Value, RpcError> {
    asked(paseo, SessionDiffRequest::new("a1")).await
}

fn modes(paseo: &FakePaseo) -> Vec<Value> {
    let requests = paseo.requests(DIFF);
    requests
        .iter()
        .map(|request| request["compare"]["mode"].clone())
        .collect()
}

#[tokio::test]
async fn a_paseo_session_is_answered_since_its_base_file_by_file() {
    let listed = json!([
        edited("src/lib.rs", "new"),
        {"path": "added.txt", "isNew": true, "isDeleted": false, "additions": 1, "deletions": 0,
         "status": "ok", "hunks": [{"oldStart": 0, "oldCount": 0, "newStart": 1, "newCount": 1,
            "lines": [{"type": "header", "content": "@@ -0,0 +1 @@"},
                      {"type": "add", "content": "hello"}]}]},
        {"path": "gone.txt", "isNew": false, "isDeleted": true, "additions": 0, "deletions": 1,
         "status": "ok", "hunks": [{"oldStart": 1, "oldCount": 1, "newStart": 0, "newCount": 0,
            "lines": [{"type": "header", "content": "@@ -1 +0,0 @@"},
                      {"type": "remove", "content": "bye"}]}]},
        {"path": "moved.txt", "oldPath": "before.txt", "isNew": false, "isDeleted": false,
         "additions": 0, "deletions": 0, "status": "ok", "hunks": []},
        {"path": "logo.png", "isNew": true, "isDeleted": false, "additions": 0, "deletions": 0,
         "status": "binary", "hunks": []},
        {"path": "long.txt", "isNew": false, "isDeleted": false, "additions": 90, "deletions": 4,
         "status": "too_large", "hunks": []},
        {"path": "untracked.txt", "isNew": true, "isDeleted": false, "additions": 0,
         "deletions": 0, "status": "too_large", "hunks": []},
        {"path": "web/bun.lock", "isNew": false, "isDeleted": false, "additions": 7,
         "deletions": 0, "status": "ok", "hunks": []},
    ]);
    let paseo = paseo(worktree(), files(&listed)).await;

    let mut answer = diff(&paseo).await.expect("answers");

    let revision = answer["revision"].take();
    assert!(revision.is_string());
    assert_eq!(
        answer,
        json!({
            "offers": ["base"],
            "compared": {"kind": "base", "name": "main"},
            "root": "/work/app",
            "revision": null,
            "files": [
                {"path": "added.txt", "status": "added", "additions": 1, "deletions": 0,
                 "patch": "@@ -0,0 +1 @@\n+hello\n"},
                {"path": "gone.txt", "status": "deleted", "additions": 0, "deletions": 1,
                 "patch": "@@ -1 +0,0 @@\n-bye\n"},
                {"path": "logo.png", "status": "added", "binary": true},
                {"path": "long.txt", "status": "modified", "additions": 90, "deletions": 4,
                 "heldBack": "unavailable"},
                {"path": "moved.txt", "previousPath": "before.txt", "status": "renamed",
                 "additions": 0, "deletions": 0, "patch": ""},
                {"path": "src/lib.rs", "status": "modified", "additions": 1, "deletions": 1,
                 "patch": "@@ -1,2 +1,2 @@\n same\n-old\n+new\n"},
                {"path": "untracked.txt", "status": "added", "heldBack": "unavailable"},
                {"path": "web/bun.lock", "status": "modified", "additions": 7, "deletions": 0,
                 "generated": true, "heldBack": "unavailable"},
            ],
        })
    );
    assert_eq!(modes(&paseo), ["all"]);
}

#[tokio::test]
async fn the_last_turn_of_a_paseo_session_is_answered_as_its_base() {
    let paseo = paseo(worktree(), files(&json!([edited("a", "new")]))).await;
    let params: SessionDiffRequest =
        serde_json::from_value(json!({"sessionId": "a1", "comparison": "last_turn"}))
            .expect("a request");

    let answer = asked(&paseo, params).await.expect("answers");

    assert_eq!(answer["compared"]["kind"], "base");
    assert_eq!(answer["offers"], json!(["base"]));
}

#[tokio::test]
async fn a_paseo_diff_too_large_as_a_whole_is_an_error() {
    let too_large = json!({
        "cwd": "/tmp", "files": [], "diffTooLarge": true,
        "error": {"code": "UNKNOWN", "message": "Diff too large to display"},
    });
    let paseo = paseo(worktree(), too_large).await;

    let refused = diff(&paseo).await.expect_err("no diff");

    assert_eq!(refused.code, error_code::INTERNAL_ERROR);
    assert!(refused.message.contains("too large"), "{refused:?}");
}

#[tokio::test]
async fn a_checkout_paseo_cannot_read_is_an_error() {
    let error = json!({"code": "UNKNOWN", "message": "git timed out"});
    let unread_status = json!({"cwd": "/tmp", "isGit": false, "repoRoot": null, "error": error});
    let unread_diff = failing("UNKNOWN", "git timed out");
    for (status, read) in [
        (unread_status, files(&json!([]))),
        (worktree(), unread_diff),
        (worktree(), json!({"error": "git timed out"})),
    ] {
        let paseo = paseo(status, read).await;

        let refused = diff(&paseo).await.expect_err("no diff");

        assert_eq!(refused.code, error_code::INTERNAL_ERROR);
        assert!(refused.message.contains("git timed out"), "{refused:?}");
    }
}

fn outside_git() -> Value {
    json!({"cwd": "/tmp", "isGit": false, "repoRoot": null, "error": null})
}

fn failing(code: &str, message: &str) -> Value {
    json!({"cwd": "/tmp", "files": [], "error": {"code": code, "message": message}})
}

#[tokio::test]
async fn a_paseo_session_outside_git_has_no_diff() {
    for status in [outside_git(), worktree()] {
        for code in ["NOT_GIT_REPO", "UNKNOWN"] {
            let paseo = paseo(status.clone(), failing(code, "Not a git repository")).await;

            assert_eq!(diff(&paseo).await, Ok(json!({"offers": []})), "{code}");
        }
    }
}

#[tokio::test]
async fn a_checkout_paseo_took_for_outside_git_when_git_failed_is_an_error() {
    for read in [failing("UNKNOWN", "git timed out"), files(&json!([]))] {
        let paseo = paseo(outside_git(), read).await;

        let refused = diff(&paseo).await.expect_err("no diff");

        assert_eq!(refused.code, error_code::INTERNAL_ERROR);
    }
}

#[tokio::test]
async fn a_paseo_session_whose_directory_is_gone_is_refused() {
    let paseo = paseo(outside_git(), files(&json!([]))).await;
    paseo.answer(
        "file_explorer_request",
        json!({"error": "ENOENT: no such file or directory"}),
    );

    let refused = diff(&paseo).await.expect_err("no directory");

    assert_eq!(refused.code, error_code::INVALID_PARAMS);
    assert_eq!(refused.reason(), Some("cwdUnavailable"));
}

#[tokio::test]
async fn with_no_base_paseo_answers_only_what_is_not_committed() {
    let unknown = json!({"baseRef": null, "comparisonBaseRef": null});
    let unreadable = json!({"baseRef": "main", "comparisonBaseRef": null});
    let alone = json!({
        "currentBranch": "main", "comparisonBaseRef": "refs/heads/main",
    });
    let on_a_fork = json!({
        "currentBranch": "main", "comparisonBaseRef": null,
        "upstreamRef": "refs/remotes/fork/main",
    });
    for status in [unknown, unreadable, alone, on_a_fork] {
        let listed = files(&json!([edited("a", "new")]));
        let paseo = paseo(with(worktree(), &status), listed).await;

        let answer = diff(&paseo).await.expect("answers");

        assert_eq!(
            answer["compared"],
            json!({"kind": "uncommitted"}),
            "{status}"
        );
        assert_eq!(answer["files"][0]["path"], "a", "{status}");
        assert_eq!(modes(&paseo), ["uncommitted"], "{status}");
    }
}

#[tokio::test]
async fn on_the_base_branch_itself_paseo_compares_with_its_upstream() {
    let since_0_20 = json!({"currentBranch": "main"});
    let before = json!({
        "currentBranch": "main", "comparisonBaseRef": null,
        "upstreamRef": "refs/remotes/origin/main",
    });
    for status in [since_0_20, before] {
        let paseo = paseo(with(worktree(), &status), files(&json!([]))).await;

        let answer = diff(&paseo).await.expect("answers");

        assert_eq!(
            answer["compared"],
            json!({"kind": "base", "name": "origin/main"}),
            "{status}"
        );
        assert_eq!(modes(&paseo), ["all"], "{status}");
    }
}

#[tokio::test]
async fn a_check_tells_whether_a_paseo_diff_is_out_of_date() {
    let paseo = paseo(worktree(), files(&json!([edited("a", "new")]))).await;
    let hub = backend(&paseo).await.expect("connects");
    let first = hub
        .diff(SessionDiffRequest::new("a1"))
        .await
        .expect("reads");
    let mut check = SessionDiffRequest::new("a1");
    check.check = first["revision"].as_str().map(str::to_owned);

    let same = hub.diff(check.clone()).await.expect("checks");
    assert_eq!(same["outdated"], false);
    assert_eq!(same["revision"], first["revision"]);
    assert_eq!(same.get("files"), None);

    paseo.answer(DIFF, files(&json!([edited("a", "newer")])));
    let changed = hub.diff(check).await.expect("checks");
    assert_eq!(changed["outdated"], true);
    assert_ne!(changed["revision"], first["revision"]);
    assert_eq!(changed.get("files"), None);
}

#[tokio::test]
async fn a_session_paseo_does_not_list_has_no_diff_to_read() {
    let paseo = paseo(worktree(), files(&json!([]))).await;

    let refused = asked(&paseo, SessionDiffRequest::new("nobody"))
        .await
        .expect_err("unknown");

    assert_eq!(refused.code, error_code::RESOURCE_NOT_FOUND);
}
