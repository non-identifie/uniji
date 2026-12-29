//! What a session's own shell calls posted on GitHub. The person shares its login, so only this
//! tells its comments from theirs.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::created::{gh_calls, subcommand};
use crate::pull_request::PullRequest;
use crate::reading::{Comment, Reading, Verdict};

/// How a comment's address ends, ahead of its number.
const ISSUE_COMMENT: &str = "issuecomment-";
const REVIEW_COMMENT: &str = "discussion_r";
const REVIEW: &str = "pullrequestreview-";
/// How the GraphQL ids of an issue comment, a review comment and a review start.
const NODE_IDS: [&str; 3] = ["IC_", "PRRC_", "PRR_"];
/// The GraphQL mutations that post one.
const POSTING: [&str; 6] = [
    "addComment",
    "addPullRequestReview",
    "addPullRequestReviewComment",
    "addPullRequestReviewThread",
    "addPullRequestReviewThreadReply",
    "submitPullRequestReview",
];
/// Members of an answer that hold comments other than the one posted.
const OF_OTHERS: [&str; 6] = [
    "comments",
    "pullRequest",
    "replyTo",
    "reviews",
    "subject",
    "thread",
];
/// The verbs of `gh pr` and `gh issue` that print no comment's address.
const SILENT: [&str; 11] = [
    "checkout",
    "checks",
    "close",
    "create",
    "edit",
    "merge",
    "new",
    "ready",
    "reopen",
    "review",
    "update-branch",
];
const REVIEW_FLAGS: [Flag; 7] = [
    ('a', "approve", false),
    ('r', "request-changes", false),
    ('c', "comment", false),
    ('b', "body", true),
    ('F', "body-file", true),
    ('R', "repo", true),
    ('\0', "attach", true),
];
/// Those of `gh api` that take a value, and the short ones that do not.
const API_FLAGS: [Flag; 11] = [
    ('X', "method", true),
    ('f', "raw-field", true),
    ('F', "field", true),
    ('q', "jq", true),
    ('H', "header", true),
    ('t', "template", true),
    ('p', "preview", true),
    ('i', "include", false),
    ('\0', "input", true),
    ('\0', "hostname", true),
    ('\0', "cache", true),
];
/// How long before its call ended a review may have been submitted.
const REVIEWING_MS: u64 = 60_000;
/// How far GitHub's clock may be ahead of this one.
const AHEAD_MS: u64 = 5_000;

/// An option's short and long names, and whether it takes a value.
type Flag = (char, &'static str, bool);

/// The comments and reviews a session posted.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub(crate) struct Posted {
    /// The end of each one's address, or its GraphQL id, whichever was printed.
    marks: BTreeSet<String>,
    reviews: BTreeSet<Reviewed>,
}

/// A `gh pr review`, which prints nothing outside a terminal. It is noted only with its pull
/// request or its text, without which it could be taken for the person's.
/// <https://github.com/cli/cli/blob/trunk/pkg/cmd/pr/review/review.go>
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Reviewed {
    verdict: Verdict,
    /// When the call ended, in Unix epoch milliseconds.
    at: u64,
    of: Option<PullRequest>,
    /// The text on the command line, without what the shell expanded there.
    text: String,
}

enum Call {
    /// It prints the address of what it posted, or its id. With `--jq .id`, a number, which
    /// follows this in the address.
    Post(Option<&'static str>),
    Review {
        verdict: Verdict,
        of: Option<PullRequest>,
        text: String,
    },
    /// It prints no comment's address.
    Silent,
    /// It may print the comments of others.
    Other,
}

impl Posted {
    /// Reads what `command` posted from what it printed. Where another `gh` may have printed the
    /// comments of others, none is taken.
    pub(crate) fn by(command: &str, output: &str, failed: bool, now: u64) -> Self {
        let mut posted = Self::default();
        let mut posts = false;
        let mut mixed = false;
        let mut numbered = BTreeSet::new();
        for call in gh_calls(command) {
            match read(&call) {
                Call::Post(number) => {
                    posts = true;
                    numbered.insert(number);
                }
                Call::Review { verdict, of, text } if !failed => {
                    let at = now;
                    posted.reviews.insert(Reviewed {
                        verdict,
                        at,
                        of,
                        text,
                    });
                }
                Call::Review { .. } | Call::Silent => {}
                Call::Other => mixed = true,
            }
        }
        if posts && !mixed {
            let number = match numbered.pop_first() {
                Some(number) if numbered.is_empty() => number,
                _ => None,
            };
            posted.marks = printed(output, number);
        }
        posted
    }

    pub(crate) fn is_empty(&self) -> bool {
        *self == Self::default()
    }

    /// This, without the reviews of another pull request. An address needs no such look, being
    /// GitHub's own for one comment.
    pub(crate) fn on(&self, pull_request: &PullRequest) -> Self {
        let mut on = self.clone();
        on.reviews
            .retain(|review| review.of.as_ref().is_none_or(|of| of == pull_request));
        on
    }

    pub(crate) fn extend(&mut self, more: Self) {
        self.marks.extend(more.marks);
        self.reviews.extend(more.reviews);
    }

    /// The ids of those `reading` holds.
    pub(crate) fn among<'a>(&self, reading: &'a Reading) -> BTreeSet<&'a str> {
        let comments = &reading.comments;
        let mut own: BTreeSet<&str> = comments
            .iter()
            .filter(|comment| self.names(comment))
            .map(|comment| comment.id.as_str())
            .collect();
        for review in &self.reviews {
            let mut near = comments.iter().filter(|comment| {
                comment.verdict == Some(review.verdict)
                    && comment.author == reading.reader
                    && comment.at + REVIEWING_MS >= review.at
                    && comment.at <= review.at + AHEAD_MS
                    && (review.of.is_some() || comment.text.trim() == review.text)
            });
            if let (Some(only), None) = (near.next(), near.next()) {
                own.insert(&only.id);
            }
        }
        own
    }

    fn names(&self, comment: &Comment) -> bool {
        let is_own = |id: &str, url: &str| {
            self.marks.contains(id) || address(url).is_some_and(|end| self.marks.contains(end))
        };
        is_own(&comment.id, &comment.url)
            || comment
                .review
                .as_ref()
                .is_some_and(|(id, url)| is_own(id, url))
    }
}

fn read(arguments: &[String]) -> Call {
    match subcommand(arguments)[..] {
        ["pr" | "issue", "comment"] => Call::Post(None),
        ["pr", "review"] => review(arguments).unwrap_or(Call::Silent),
        ["pr" | "issue", verb] if SILENT.contains(&verb) => Call::Silent,
        ["api", _] => api(arguments).unwrap_or(Call::Other),
        _ => Call::Other,
    }
}

/// `None` for one that says nothing, or that nothing tells from the person's.
fn review(arguments: &[String]) -> Option<Call> {
    let given = Options::read(arguments, &REVIEW_FLAGS);
    let on = |name: &str| given.last(name).is_some_and(|value| value != "false");
    let verdict = match (on("approve"), on("request-changes"), on("comment")) {
        (true, false, false) => Verdict::Approved,
        (false, true, false) => Verdict::ChangesRequested,
        (false, false, true) => Verdict::Commented,
        _ => return None,
    };
    let speaks = ["body", "body-file", "attach"];
    if !speaks.iter().any(|name| given.last(name).is_some()) {
        return None;
    }
    let of = given
        .words
        .get(2)
        .and_then(|named| pull_request(named, given.last("repo")));
    let text = given.last("body").unwrap_or_default().trim().to_string();
    (of.is_some() || !text.is_empty()).then_some(Call::Review { verdict, of, text })
}

/// The pull request a selector names by itself, or as a number with its repository.
fn pull_request(named: &str, repo: Option<&str>) -> Option<PullRequest> {
    if let Ok(pull_request) = named.parse() {
        return Some(pull_request);
    }
    let repo = repo?.trim_start_matches("https://");
    let number = named.trim_start_matches('#');
    let host = if repo.matches('/').count() == 1 {
        "github.com/"
    } else {
        ""
    };
    format!("https://{host}{repo}/pull/{number}").parse().ok()
}

/// A `gh api` that posts a comment, a reply or a review.
fn api(arguments: &[String]) -> Option<Call> {
    let given = Options::read(arguments, &API_FLAGS);
    let path = given.words.get(1)?.split('?').next()?;
    if *path == *"graphql" {
        let query = given
            .all(&["raw-field", "field"])
            .find_map(|field| field.strip_prefix("query="))?;
        let mut names = query.split(|c: char| !c.is_ascii_alphanumeric());
        let posts =
            query.trim_start().starts_with("mutation") && names.any(|name| POSTING.contains(&name));
        return posts.then_some(Call::Post(None));
    }
    let mut parts = path.rsplit('/');
    let starts = match parts.next()? {
        "replies" => REVIEW_COMMENT,
        "reviews" => REVIEW,
        "events" if path.contains("/reviews/") => REVIEW,
        "comments" if path.contains("pulls/") => REVIEW_COMMENT,
        "comments" if path.contains("issues/") => ISSUE_COMMENT,
        _ => return None,
    };
    let posts = match given.last("method") {
        Some(method) => method.eq_ignore_ascii_case("POST"),
        None => given.all(&["raw-field", "field", "input"]).next().is_some(),
    };
    let is_id = given.last("jq").is_some_and(|jq| jq.trim() == ".id");
    posts.then_some(Call::Post(is_id.then_some(starts)))
}

/// The options of a command, by their long names, and its other words.
struct Options<'a> {
    given: Vec<(&'a str, &'a str)>,
    words: Vec<&'a str>,
}

impl<'a> Options<'a> {
    fn read(arguments: &'a [String], flags: &[Flag]) -> Self {
        let mut given = Vec::new();
        let mut words = Vec::new();
        let mut rest = arguments.iter().map(String::as_str);
        while let Some(word) = rest.next() {
            if word == "--" {
                words.extend(rest.by_ref());
            } else if let Some(option) = word.strip_prefix("--") {
                let (name, value) = match option.split_once('=') {
                    Some((name, value)) => (name, Some(value)),
                    None => (option, None),
                };
                let valued = flags
                    .iter()
                    .any(|(_, long, valued)| *long == name && *valued);
                let value = value.or_else(|| if valued { rest.next() } else { Some("true") });
                given.push((name, value.unwrap_or_default()));
            } else if let Some(cluster) = word.strip_prefix('-').filter(|rest| !rest.is_empty()) {
                for (at, short) in cluster.char_indices() {
                    let Some((_, long, valued)) = flags.iter().find(|flag| flag.0 == short) else {
                        continue;
                    };
                    let after = &cluster[at + short.len_utf8()..];
                    if *valued && after.is_empty() {
                        given.push((long, rest.next().unwrap_or_default()));
                    } else if *valued || after.starts_with('=') {
                        given.push((long, after.strip_prefix('=').unwrap_or(after)));
                        break;
                    } else {
                        given.push((long, "true"));
                    }
                }
            } else {
                words.push(word);
            }
        }
        Self { given, words }
    }

    fn all(&self, names: &'a [&str]) -> impl Iterator<Item = &'a str> {
        let given = self.given.iter();
        given
            .filter(|(name, _)| names.contains(name))
            .map(|(_, value)| *value)
    }

    fn last(&self, name: &str) -> Option<&'a str> {
        let mut given = self.given.iter().rev();
        given.find(|(held, _)| *held == name).map(|held| held.1)
    }
}

/// The marks that stand alone on a line, or in an object as GitHub answers one. A number alone
/// is one after `number`.
fn printed(output: &str, number: Option<&str>) -> BTreeSet<String> {
    let mut found = BTreeSet::new();
    let mut rest = output.trim_start();
    while !rest.is_empty() {
        let mut taken = 0;
        if rest.starts_with(['{', '[']) {
            let mut values = serde_json::Deserializer::from_str(rest).into_iter::<Value>();
            if let Some(Ok(value)) = values.next() {
                taken = values.byte_offset();
                in_answer(&value, &mut found);
            }
        }
        if taken == 0 {
            taken = rest.find('\n').unwrap_or(rest.len());
            let line = rest[..taken].trim().trim_matches('"');
            found.extend(mark(line));
            if let Some(starts) = number.filter(|_| is_number(line)) {
                found.insert(format!("{starts}{line}"));
            }
        }
        rest = rest[taken..].trim_start();
    }
    found
}

fn in_answer(value: &Value, found: &mut BTreeSet<String>) {
    match value {
        Value::Object(members) => {
            for (key, value) in members {
                match value.as_str() {
                    Some(text) if ["html_url", "url", "id", "node_id"].contains(&key.as_str()) => {
                        found.extend(mark(text));
                    }
                    _ if OF_OTHERS.contains(&key.as_str()) => {}
                    _ => in_answer(value, found),
                }
            }
        }
        Value::Array(values) => values.iter().for_each(|value| in_answer(value, found)),
        _ => {}
    }
}

fn mark(text: &str) -> Option<String> {
    let is_id =
        NODE_IDS.iter().any(|start| text.starts_with(start)) && !text.contains(char::is_whitespace);
    let mark = if is_id { Some(text) } else { address(text) };
    mark.map(str::to_string)
}

/// The end of a comment's address, which holds its number.
fn address(url: &str) -> Option<&str> {
    let (_, end) = url.strip_prefix("https://")?.rsplit_once('#')?;
    let mut starts = [ISSUE_COMMENT, REVIEW_COMMENT, REVIEW].into_iter();
    let number = starts.find_map(|start| end.strip_prefix(start))?;
    is_number(number).then_some(end)
}

fn is_number(text: &str) -> bool {
    !text.is_empty() && text.chars().all(|c| c.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    const ONE: &str = "https://github.com/o/r/pull/7#issuecomment-11";
    const TWO: &str = "https://github.com/o/r/pull/7#discussion_r22";
    const REPLY: &str = "gh api repos/o/r/pulls/7/comments/5/replies -f body=Done";

    #[track_caller]
    fn assert_marks(command: &str, output: &str, expected: &[&str]) {
        let posted = Posted::by(command, output, false, 0);
        let marks: Vec<&str> = posted.marks.iter().map(String::as_str).collect();
        assert_eq!(marks, expected, "{command}");
    }

    #[test]
    fn a_comment_is_known_by_the_address_it_printed() {
        for command in [
            "gh pr comment 7 --body Done",
            "gh pr comment --edit-last -b x",
            "gh issue comment 7 -b x",
            "cd r && env -u GH_TOKEN gh pr comment 7 -F body.md",
        ] {
            assert_marks(command, &format!("{ONE}\n"), &["issuecomment-11"]);
        }
    }

    #[test]
    fn a_reply_is_known_by_what_the_api_answered() {
        let answer = serde_json::json!({
            "id": 22, "node_id": "PRRC_a", "html_url": TWO, "body": format!("See {ONE}"),
            "url": "https://api.github.com/repos/o/r/pulls/comments/22",
            "user": {"node_id": "U_a", "html_url": "https://github.com/ann"},
        });
        assert_marks(REPLY, &answer.to_string(), &["PRRC_a", "discussion_r22"]);
        assert_marks(&format!("{REPLY} --jq .html_url"), TWO, &["discussion_r22"]);
        assert_marks(&format!("{REPLY} --jq .id"), "22\n", &["discussion_r22"]);
        assert_marks(&format!("{REPLY} --jq .in_reply_to_id"), "5\n", &[]);
        let answer = r#"{"data":{"reply":{"comment":{"id":"PRRC_b","replyTo":{"id":"PRRC_c"}}}}}"#;
        let mutation = "query=mutation($b: String!) { addPullRequestReviewThreadReply }";
        for option in ["-f ", "-f", "--raw-field ", "--raw-field=", "--field="] {
            let command = format!("gh api graphql {option}'{mutation}' -f b=Done");
            assert_marks(&command, answer, &["PRRC_b"]);
        }
        let resolved = "gh api graphql -f query='mutation { resolveReviewThread }' --jq .url";
        assert_marks(resolved, TWO, &[]);
    }

    #[test]
    fn replies_from_a_loop_are_all_its_own() {
        let command = format!("for id in 5 6; do {REPLY}; done");
        let output = format!("{{\"html_url\":\"{ONE}\"}}{{\"html_url\":\"{TWO}\"}}");
        assert_marks(&command, &output, &["discussion_r22", "issuecomment-11"]);
    }

    #[test]
    fn what_was_only_read_is_not_its_own() {
        for command in [
            "gh pr view 7 --json comments --jq '.comments[].url'",
            "gh api repos/o/r/pulls/7/comments --jq '.[].html_url'",
            "gh api -X GET repos/o/r/pulls/7/comments -f per_page=5 --jq '.[].html_url'",
            "gh api graphql -f query='query { x }' --jq .url",
            "gh api -X PATCH repos/o/r/issues/comments/11 -f body=x --jq .html_url",
            "echo 'gh pr comment 7'",
        ] {
            assert_marks(command, ONE, &[]);
        }
        let hidden = "gh pr comment 7 -b Done >/dev/null; gh pr view 7 --json comments --jq x";
        assert_marks(hidden, ONE, &[]);
        let merged = "gh pr comment 7 -b Done && gh pr merge 7";
        assert_marks(merged, ONE, &["issuecomment-11"]);
    }

    #[test]
    fn a_number_counts_only_where_it_was_asked_for() {
        assert_marks(&format!("echo 5; {REPLY} --silent"), "5\n", &[]);
    }

    #[track_caller]
    fn assert_reviewed(command: &str, expected: Option<(Verdict, Option<u64>, &str)>) {
        let posted = Posted::by(command, "", false, 5);
        let noted = posted.reviews.first().map(|review| {
            let of = review.of.as_ref().map(PullRequest::number);
            (review.verdict, of, review.text.as_str())
        });
        assert_eq!(noted, expected, "{command}");
    }

    #[test]
    fn a_review_is_noted_with_its_pull_request_or_its_text() {
        use Verdict::{Approved, ChangesRequested, Commented};
        for (command, expected) in [
            ("gh pr review -c -b Fine 8", (Commented, None, "Fine")),
            (
                "gh pr review 8 -R o/r -cb Fine",
                (Commented, Some(8), "Fine"),
            ),
            (
                "gh pr review https://github.com/o/r/pull/8 -r -F x.md",
                (ChangesRequested, Some(8), ""),
            ),
            (
                "gh pr -R github.com/o/r review 8 --body=-a --approve",
                (Approved, Some(8), "-a"),
            ),
            (
                "gh pr review 7 --approve=false --comment -b Fine",
                (Commented, None, "Fine"),
            ),
        ] {
            assert_reviewed(command, Some(expected));
        }
        for command in [
            "gh pr review 7 --comment -b \"$(cat body.md)\"",
            "gh pr review -r -F body.md",
            "gh pr review 7 -R o/r --approve",
        ] {
            assert_reviewed(command, None);
        }
        assert!(Posted::by("gh pr review 7 -c -b x", "", true, 5).is_empty());
    }

    #[test]
    fn a_review_of_another_pull_request_is_left_out() {
        let posted = Posted::by("gh pr review 8 -R o/r -c -b x", "", false, 5);
        let on = |url: &str| posted.on(&url.parse().expect("a pull request")).is_empty();
        assert!(on("https://github.com/o/r/pull/7") && on("https://github.com/o/s/pull/8"));
        assert!(!on("https://github.com/o/r/pull/8"));
    }
}
