//! What one read of a pull request on GitHub says.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use uniji_protocol::time::millis;

use crate::ignored::Ignored;

pub(crate) const QUERY: &str = "\
query($owner: String!, $repo: String!, $number: Int!) {
  viewer { login }
  repository(owner: $owner, name: $repo) { pullRequest(number: $number) {
    title isDraft state mergeable mergeStateStatus reviewDecision mergedAt closedAt
    baseRefName headRefOid isCrossRepository
    latestOpinionatedReviews(first: 20, writersOnly: true) { nodes { state } }
    commits(last: 1) { nodes { commit { statusCheckRollup { contexts(first: 100) { nodes {
      __typename
      ... on CheckRun { id databaseId name conclusion detailsUrl
        checkSuite { app { slug } workflowRun { event workflow { databaseId name } } } }
      ... on StatusContext { id context state targetUrl }
    } } } } } }
    comments(last: 100) { nodes { id body createdAt url author { __typename login } } }
    reviews(last: 50) { nodes { id state body submittedAt url author { __typename login } } }
    reviewThreads(last: 100) { nodes { comments(last: 20) { nodes {
      id body createdAt url path line author { __typename login }
      pullRequestReview { id url body submittedAt }
    } } } }
  } }
}";

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reading {
    /// The login this was read with.
    pub(crate) reader: String,
    pub(crate) state: State,
    pub(crate) merge: Merge,
    pub(crate) base: String,
    /// The head commit.
    pub(crate) head: String,
    /// The head branch is in another repository.
    pub(crate) from_fork: bool,
    /// The checks whose latest run on the head commit failed.
    pub(crate) failing: Vec<FailedCheck>,
    /// The submitted comments and reviews that say something, oldest first.
    pub(crate) comments: Vec<Comment>,
}

/// What a person is shown of the pull request, beside its [`Reading`]. A change here alone is no
/// news for its session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Glance {
    pub(crate) title: String,
    pub(crate) draft: bool,
    /// GitHub would refuse the merge for now, as for a review it requires.
    pub(crate) held_back: bool,
    pub(crate) review: Review,
    pub(crate) checks: Checks,
    /// When it was merged or closed, in Unix epoch milliseconds.
    pub(crate) ended_at: Option<u64>,
}

/// Where the reviews of those who may write stand.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Review {
    ChangesRequested,
    Required,
    Approved,
    #[default]
    NoneYet,
}

/// The latest runs on the head commit.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Checks {
    /// The names of those that failed.
    pub(crate) failed: Vec<String>,
    pub(crate) running: usize,
    pub(crate) passed: usize,
    pub(crate) skipped: usize,
    /// Ended with no verdict, as when cancelled.
    pub(crate) stopped: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum State {
    Open,
    Closed,
    Merged,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum Merge {
    Mergeable,
    Conflicting,
    /// GitHub has not worked it out yet.
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FailedCheck {
    /// Its run's id, which a later run of the same check does not share.
    pub(crate) id: String,
    pub(crate) name: String,
    pub(crate) url: Option<String>,
    /// The GitHub Actions job whose log can be read.
    pub(crate) job: Option<u64>,
}

/// What a review concludes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Verdict {
    Approved,
    ChangesRequested,
    Commented,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Comment {
    pub(crate) id: String,
    pub(crate) author: String,
    pub(crate) by_bot: bool,
    /// It carries one of the markers the person set, or belongs to a review that does.
    pub(crate) by_agent: bool,
    /// What it concludes, when it is a review.
    pub(crate) verdict: Option<Verdict>,
    /// The id and the URL of the review it belongs to.
    pub(crate) review: Option<(String, String)>,
    pub(crate) text: String,
    /// When it became visible, in Unix epoch milliseconds.
    pub(crate) at: u64,
    pub(crate) url: String,
    /// The file, and the line unless the code there has changed since.
    pub(crate) place: Option<(String, Option<u64>)>,
}

impl Reading {
    /// The two sides a conflict is between: the base branch and the head commit.
    pub(crate) fn sides(&self) -> (String, String) {
        (self.base.clone(), self.head.clone())
    }
}

/// GitHub's answer to [`QUERY`], less what is `ignored`.
///
/// # Errors
///
/// When `answer` is not one, or names no pull request.
pub(crate) fn read(answer: &[u8], ignored: &Ignored) -> anyhow::Result<(Reading, Glance)> {
    let answer: Answer = serde_json::from_slice(answer)?;
    let reader = answer.data.viewer.login;
    let found = answer
        .data
        .repository
        .and_then(|repository| repository.pull_request)
        .ok_or_else(|| anyhow::anyhow!("GitHub knows no such pull request"))?;
    let runs = found
        .commits
        .nodes
        .into_iter()
        .filter_map(|node| node.commit.status_check_rollup)
        .flat_map(|rollup| rollup.contexts.nodes);
    let (failing, checks) = checks(runs, ignored);
    let opinions = found.latest_opinionated_reviews.nodes;
    let holds = |state: &str| opinions.iter().any(|review| review.state == state);
    let decision = found.review_decision.as_deref();
    let review = if decision == Some("CHANGES_REQUESTED") || holds("CHANGES_REQUESTED") {
        Review::ChangesRequested
    } else if decision == Some("REVIEW_REQUIRED") {
        Review::Required
    } else if decision == Some("APPROVED") || holds("APPROVED") {
        Review::Approved
    } else {
        Review::NoneYet
    };
    let ended_at = found.merged_at.or(found.closed_at);
    let glance = Glance {
        title: found.title,
        draft: found.is_draft,
        held_back: matches!(found.merge_state_status.as_str(), "BLOCKED" | "BEHIND"),
        review,
        checks,
        ended_at: ended_at.as_deref().and_then(millis),
    };
    let mut comments: Vec<Comment> = found
        .comments
        .nodes
        .into_iter()
        .filter_map(|said| comment(said, None, ignored))
        .chain(
            found
                .reviews
                .nodes
                .into_iter()
                .filter_map(|review| submitted(review, ignored)),
        )
        .chain(found.review_threads.nodes.into_iter().flat_map(|thread| {
            thread.comments.nodes.into_iter().filter_map(|inline| {
                let place = inline
                    .said
                    .path
                    .clone()
                    .map(|path| (path, inline.said.line));
                let mut read = comment(inline.said, place, ignored)?;
                if let Some(review) = inline.pull_request_review {
                    read.at = millis(review.submitted_at.as_deref()?)?;
                    read.by_agent |= ignored.marks(&review.body);
                    read.review = Some((review.id, review.url));
                }
                Some(read)
            })
        }))
        .collect();
    comments.sort_by(|a, b| (a.at, &a.id).cmp(&(b.at, &b.id)));
    let reading = Reading {
        reader,
        state: found.state,
        merge: found.mergeable,
        base: found.base_ref_name,
        head: found.head_ref_oid,
        from_fork: found.is_cross_repository,
        failing,
        comments,
    };
    Ok((reading, glance))
}

/// What starts the check, and its name. Two workflows may share a name, and one workflow runs
/// apart for each event.
type CheckKey = (String, String);

/// How the latest run of a check went.
enum Went {
    Failed(FailedCheck),
    Running,
    Passed,
    Skipped,
    Stopped,
}

/// A commit keeps every run a check had on it, so only each one's latest counts.
fn checks(runs: impl Iterator<Item = Context>, ignored: &Ignored) -> (Vec<FailedCheck>, Checks) {
    let mut latest: BTreeMap<CheckKey, (u64, Went)> = BTreeMap::new();
    for run in runs {
        let (key, order, went) = match run {
            Context::CheckRun(run) => check_run(run),
            Context::StatusContext(status) if !ignored.has_status(&status.context) => {
                let went = match status.state.as_str() {
                    "FAILURE" | "ERROR" => Went::Failed(FailedCheck {
                        id: status.id,
                        name: status.context.clone(),
                        url: status.target_url,
                        job: None,
                    }),
                    "SUCCESS" => Went::Passed,
                    _ => Went::Running,
                };
                ((String::new(), status.context), 0, went)
            }
            Context::StatusContext(_) | Context::Other => continue,
        };
        if latest.get(&key).is_none_or(|held| order >= held.0) {
            latest.insert(key, (order, went));
        }
    }
    let mut failing = Vec::new();
    let mut checks = Checks::default();
    for (_, went) in latest.into_values() {
        match went {
            Went::Failed(check) => {
                checks.failed.push(check.name.clone());
                failing.push(check);
            }
            Went::Running => checks.running += 1,
            Went::Passed => checks.passed += 1,
            Went::Skipped => checks.skipped += 1,
            Went::Stopped => checks.stopped += 1,
        }
    }
    (failing, checks)
}

fn check_run(run: CheckRun) -> (CheckKey, u64, Went) {
    let app = run.check_suite.app.map(|app| app.slug).unwrap_or_default();
    let on_actions = app == "github-actions";
    let (source, name) = match run.check_suite.workflow_run {
        Some(from) => (
            format!("{:?} {}", from.workflow.database_id, from.event),
            format!("{} / {}", from.workflow.name, run.name),
        ),
        None => (app, run.name),
    };
    let went = match run.conclusion.as_deref() {
        Some("FAILURE" | "TIMED_OUT" | "STARTUP_FAILURE") => Went::Failed(FailedCheck {
            id: run.id,
            name: name.clone(),
            url: run.details_url,
            job: run.database_id.filter(|_| on_actions),
        }),
        Some("SUCCESS" | "NEUTRAL") => Went::Passed,
        Some("SKIPPED") => Went::Skipped,
        Some(_) => Went::Stopped,
        None => Went::Running,
    };
    ((source, name), run.database_id.unwrap_or_default(), went)
}

/// `None` for one that says nothing, is not submitted, or whose author's account is gone.
fn comment(said: Said, place: Option<(String, Option<u64>)>, ignored: &Ignored) -> Option<Comment> {
    let author = said.author?;
    if said.body.trim().is_empty() {
        return None;
    }
    Some(Comment {
        id: said.id,
        by_bot: author.typename == "Bot",
        author: author.login,
        by_agent: ignored.marks(&said.body),
        verdict: None,
        review: None,
        at: millis(said.created_at.as_deref()?)?,
        text: said.body,
        url: said.url,
        place,
    })
}

/// A review with no text only holds inline comments, unless it requests changes.
fn submitted(review: RawReview, ignored: &Ignored) -> Option<Comment> {
    let verdict = match review.state.as_str() {
        "APPROVED" => Verdict::Approved,
        "CHANGES_REQUESTED" => Verdict::ChangesRequested,
        "COMMENTED" => Verdict::Commented,
        _ => return None,
    };
    if review.body.trim().is_empty() && verdict != Verdict::ChangesRequested {
        return None;
    }
    let author = review.author?;
    Some(Comment {
        id: review.id,
        by_bot: author.typename == "Bot",
        author: author.login,
        by_agent: ignored.marks(&review.body),
        verdict: Some(verdict),
        review: None,
        at: millis(review.submitted_at.as_deref()?)?,
        text: review.body,
        url: review.url,
        place: None,
    })
}

#[derive(Deserialize)]
struct Answer {
    data: Data,
}

#[derive(Deserialize)]
struct Data {
    viewer: Viewer,
    repository: Option<Repository>,
}

#[derive(Deserialize)]
struct Viewer {
    login: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Repository {
    pull_request: Option<Found>,
}

#[derive(Deserialize)]
struct Nodes<T> {
    nodes: Vec<T>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Found {
    title: String,
    is_draft: bool,
    state: State,
    mergeable: Merge,
    merge_state_status: String,
    review_decision: Option<String>,
    merged_at: Option<String>,
    closed_at: Option<String>,
    base_ref_name: String,
    head_ref_oid: String,
    is_cross_repository: bool,
    commits: Nodes<CommitNode>,
    comments: Nodes<Said>,
    reviews: Nodes<RawReview>,
    latest_opinionated_reviews: Nodes<Opinion>,
    review_threads: Nodes<Thread>,
}

#[derive(Deserialize)]
struct Opinion {
    state: String,
}

#[derive(Deserialize)]
struct CommitNode {
    commit: Commit,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Commit {
    status_check_rollup: Option<Rollup>,
}

#[derive(Deserialize)]
struct Rollup {
    contexts: Nodes<Context>,
}

#[derive(Deserialize)]
#[serde(tag = "__typename")]
enum Context {
    CheckRun(CheckRun),
    StatusContext(StatusContext),
    #[serde(other)]
    Other,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckRun {
    id: String,
    database_id: Option<u64>,
    name: String,
    conclusion: Option<String>,
    details_url: Option<String>,
    check_suite: CheckSuite,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CheckSuite {
    app: Option<App>,
    workflow_run: Option<WorkflowRun>,
}

#[derive(Deserialize)]
struct App {
    slug: String,
}

#[derive(Deserialize)]
struct WorkflowRun {
    event: String,
    workflow: Workflow,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Workflow {
    database_id: Option<u64>,
    name: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StatusContext {
    id: String,
    context: String,
    state: String,
    target_url: Option<String>,
}

#[derive(Deserialize)]
struct Author {
    #[serde(rename = "__typename")]
    typename: String,
    login: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Said {
    id: String,
    body: String,
    created_at: Option<String>,
    url: String,
    author: Option<Author>,
    path: Option<String>,
    line: Option<u64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawReview {
    id: String,
    state: String,
    body: String,
    submitted_at: Option<String>,
    url: String,
    author: Option<Author>,
}

#[derive(Deserialize)]
struct Thread {
    comments: Nodes<Inline>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Inline {
    #[serde(flatten)]
    said: Said,
    pull_request_review: Option<InlineReview>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct InlineReview {
    id: String,
    url: String,
    body: String,
    submitted_at: Option<String>,
}
