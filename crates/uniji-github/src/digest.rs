//! The message a session is woken with.

use std::fmt::Write as _;

use uniji_cli::terminal::neutralize;

use crate::ignored::Ignored;
use crate::pull_request::PullRequest;
use crate::reading::{Reading, Verdict};
use crate::sent::News;

pub(crate) const LOG_LINES: usize = 20;
const LONGEST_LINE: usize = 400;
const LONGEST_COMMENT: usize = 4_000;

/// What the reading does not hold, asked for once there is something to send.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(crate) struct Details {
    /// The end of each failing check's log, in the checks' order; `None` when it has none to read.
    pub(crate) logs: Vec<Option<String>>,
    /// The files both branches changed; empty when not known.
    pub(crate) both_changed: Vec<String>,
}

pub(crate) fn compose(
    pull_request: &PullRequest,
    reading: &Reading,
    news: &News,
    details: &Details,
    ignored: &Ignored,
) -> String {
    let commit = reading.head.get(..9).unwrap_or(&reading.head);
    if news.merged {
        return format!(
            "{pull_request} is merged, read at commit {commit}. Uniji's GitHub plugin sends this, \
             because this session asked to be woken for what it left until the merge.\n"
        );
    }
    let mut text = format!(
        "{pull_request} needs work, read at commit {commit}. Uniji's GitHub plugin sends this; \
         what is quoted comes from GitHub.\n"
    );
    if !news.failing.is_empty() {
        text.push_str("\n## Failing checks\n");
        for (at, check) in news.failing.iter().enumerate() {
            let _ = write!(text, "\n- {}", one_line(&check.name));
            if let Some(url) = &check.url {
                let _ = write!(text, ": {}", one_line(url));
            }
            text.push('\n');
            if let Some(log) = details.logs.get(at).and_then(Option::as_deref) {
                let _ = writeln!(text, "  The end of its log:\n\n{}", quoted(log, "  > "));
            }
        }
    }
    if news.conflict {
        let _ = writeln!(
            text,
            "\n## Conflict\n\nIt conflicts with `{}`.",
            reading.base
        );
        if !details.both_changed.is_empty() {
            text.push_str("Both branches changed:\n\n");
            for file in &details.both_changed {
                let _ = writeln!(text, "- {}", one_line(file));
            }
        }
    }
    if !news.comments.is_empty() {
        text.push_str("\n## Comments\n");
        for comment in &news.comments {
            let _ = write!(text, "\n@{}", comment.author);
            if comment.verdict == Some(Verdict::ChangesRequested) {
                text.push_str(" requests changes");
            }
            match &comment.place {
                Some((path, Some(line))) => {
                    let _ = write!(text, " on {}:{line}", one_line(path));
                }
                Some((path, None)) => {
                    let _ = write!(text, " on {}", one_line(path));
                }
                None => {}
            }
            let _ = writeln!(text, ", {}", one_line(&comment.url));
            if !comment.text.trim().is_empty() {
                let _ = writeln!(text, "\n{}", quoted(&cut(&comment.text), "> "));
            }
        }
    }
    let _ = match ignored.comment_markers.first() {
        Some(marker) => writeln!(
            text,
            "\nPut `{}` in anything you post on GitHub, so that it does not wake this session.",
            one_line(marker)
        ),
        None => writeln!(
            text,
            "\nPost on GitHub with `gh`, in a shell call that reads no comments, so that it does \
             not wake this session."
        ),
    };
    text
}

/// The last lines of what `gh run view --log-failed` prints, without the job, the step and the
/// time that start each.
pub(crate) fn log_end(log: &str) -> Option<String> {
    let lines: Vec<&str> = log
        .lines()
        .map(|line| {
            let said = line.splitn(3, '\t').nth(2).unwrap_or(line);
            let said = said.trim_start_matches('\u{feff}');
            match said.split_once(' ') {
                Some((time, rest)) if time.ends_with('Z') && time.contains('T') => rest,
                _ => said,
            }
        })
        .filter(|line| !line.trim().is_empty())
        .collect();
    let end = lines[lines.len().saturating_sub(LOG_LINES)..].join("\n");
    (!end.is_empty()).then_some(end)
}

fn quoted(text: &str, with: &str) -> String {
    text.lines()
        .map(|line| {
            let line: String = line.chars().take(LONGEST_LINE).collect();
            format!("{with}{}", neutralize(&line))
                .trim_end()
                .to_string()
        })
        .collect::<Vec<_>>()
        .join("\n")
}

fn cut(text: &str) -> String {
    if text.chars().count() <= LONGEST_COMMENT {
        return text.to_string();
    }
    let kept: String = text.chars().take(LONGEST_COMMENT).collect();
    format!("{kept}\n[cut, the rest is at the link]")
}

pub(crate) fn one_line(text: &str) -> String {
    let text = text.split_whitespace().collect::<Vec<_>>().join(" ");
    neutralize(&text).into_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_logs_end_drops_what_starts_each_line() {
        let log: Vec<String> = (0..30)
            .map(|at| format!("test\tRun tests\t2026-12-27T16:51:16.1234567Z line {at}"))
            .collect();
        let end = log_end(&log.join("\n")).expect("an end");
        assert_eq!(end.lines().count(), LOG_LINES);
        assert!(end.starts_with("line 10\n"), "{end}");
        assert!(end.ends_with("line 29"), "{end}");
        assert_eq!(log_end("\n"), None);
    }

    #[test]
    fn a_quote_keeps_every_line_quoted_and_disarmed() {
        assert_eq!(
            quoted("a\n\n## b\u{1b}[31m", "> "),
            "> a\n>\n> ## b\\x1b[31m"
        );
    }
}
