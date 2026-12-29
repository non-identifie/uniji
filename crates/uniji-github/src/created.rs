//! The pull requests a shell call opened with `gh pr create`.

use crate::pull_request::PullRequest;
use crate::shell;

/// Words a command can follow.
const KEYWORDS: [&str; 9] = [
    "!", "{", "do", "elif", "else", "if", "then", "until", "while",
];
/// Programs that run the command after their own words: how many come ahead of it, and the options
/// that take the next word.
const WRAPPERS: [(&str, usize, &[&str]); 8] = [
    ("command", 0, &[]),
    ("env", 0, &["-u", "--unset", "-C", "--chdir"]),
    ("exec", 0, &["-a"]),
    ("gtimeout", 1, &["-k", "--kill-after", "-s", "--signal"]),
    ("nohup", 0, &[]),
    ("rtk", 0, &[]),
    ("time", 0, &[]),
    ("timeout", 1, &["-k", "--kill-after", "-s", "--signal"]),
];
const SHELLS: [&str; 3] = ["bash", "sh", "zsh"];

/// What `gh pr create` says ahead of the URL of the branch's older pull request.
const EXISTS: &str = "already exists:";

/// Reads the URL `gh pr create` prints once it opened one. The exit code decides nothing: `gh`
/// fails when only an upload did, a later command has its own code, and Codex reports none. More
/// URLs than creations leave open which were opened, so none is taken.
pub(crate) fn opened(command: &str, output: &str) -> Vec<PullRequest> {
    let creations = creations(command);
    if creations == 0 {
        return Vec::new();
    }
    let mut found = printed(output, |line| line.trim().parse().into_iter().collect());
    if found.is_empty() {
        found = printed(output, within);
    }
    if found.len() > creations {
        found.clear();
    }
    found
}

fn printed(output: &str, read: impl Fn(&str) -> Vec<PullRequest>) -> Vec<PullRequest> {
    let mut found = Vec::new();
    let mut before = "";
    for line in output.lines() {
        if !before.trim_end().ends_with(EXISTS) {
            for pull_request in read(line) {
                if !found.contains(&pull_request) {
                    found.push(pull_request);
                }
            }
        }
        before = line;
    }
    found
}

fn within(line: &str) -> Vec<PullRequest> {
    line.split(|c: char| c.is_whitespace() || "\"'`<>()[]=".contains(c))
        .filter_map(|word| word.trim_end_matches(['.', ',', ';', ':']).parse().ok())
        .collect()
}

fn creations(line: &str) -> usize {
    gh_calls(line)
        .iter()
        .filter(|arguments| !is_dry(arguments) && is_pr_create(arguments))
        .count()
}

/// The arguments of each `gh` that `line` runs, inside `sh -c` too.
pub(crate) fn gh_calls(line: &str) -> Vec<Vec<String>> {
    let mut calls = Vec::new();
    for words in shell::commands(line) {
        match script(&words) {
            Some(script) => {
                let inner = shell::commands(script);
                calls.extend(inner.iter().filter_map(|words| gh_arguments(words)));
            }
            None => calls.extend(gh_arguments(&words)),
        }
    }
    calls
}

fn gh_arguments(words: &[String]) -> Option<Vec<String>> {
    let (gh, arguments) = program(words).split_first()?;
    (name(gh) == "gh").then(|| arguments.to_vec())
}

/// The words from the program on, past the wrappers that run it.
fn program(words: &[String]) -> &[String] {
    let is_ahead = |word: &String| {
        KEYWORDS.contains(&word.as_str())
            || word.split_once('=').is_some_and(|(name, _)| {
                !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            })
    };
    let start = words.iter().position(|word| !is_ahead(word));
    let words = &words[start.unwrap_or(words.len())..];
    let wrapper = words
        .first()
        .and_then(|word| WRAPPERS.iter().find(|(wrapper, ..)| *wrapper == name(word)));
    match wrapper {
        Some((_, ahead, valued)) => {
            let rest = past_options(&words[1..], valued);
            program(rest.get(*ahead..).unwrap_or_default())
        }
        None => words,
    }
}

fn past_options<'a>(mut words: &'a [String], valued: &[&str]) -> &'a [String] {
    while let Some(option) = words.first().filter(|word| word.starts_with('-')) {
        let taken = if valued.contains(&option.as_str()) {
            2
        } else {
            1
        };
        words = words.get(taken..).unwrap_or_default();
    }
    words
}

fn name(word: &str) -> &str {
    word.rsplit('/').next().unwrap_or(word)
}

/// What `sh -c` runs.
fn script(words: &[String]) -> Option<&str> {
    let words = program(words);
    if !SHELLS.contains(&name(words.first()?)) {
        return None;
    }
    let takes_script = |word: &String| word.starts_with('-') && word.ends_with('c');
    let at = words.iter().position(takes_script)?;
    words.get(at + 1).map(String::as_str)
}

fn is_dry(arguments: &[String]) -> bool {
    arguments
        .iter()
        .any(|word| ["--dry-run", "--dry-run=true"].contains(&word.as_str()))
}

fn is_pr_create(arguments: &[String]) -> bool {
    matches!(subcommand(arguments)[..], ["pr", "create" | "new"])
}

/// The first two words that name what `gh` does, such as `pr create`.
pub(crate) fn subcommand(arguments: &[String]) -> Vec<&str> {
    let mut named = Vec::new();
    let mut arguments = arguments.iter();
    while let Some(word) = arguments.next() {
        if ["-R", "--repo"].contains(&word.as_str()) {
            arguments.next();
        } else if !word.starts_with('-') {
            named.push(word.as_str());
        }
        if named.len() == 2 {
            break;
        }
    }
    named
}

#[cfg(test)]
mod tests {
    use super::*;

    const URL: &str = "https://github.com/o/r/pull/7";

    fn numbers(command: &str, output: &str) -> Vec<String> {
        let opened = opened(command, output);
        opened.iter().map(ToString::to_string).collect()
    }

    #[test]
    fn a_creation_is_read_however_it_is_run() {
        for command in [
            "gh pr create --fill",
            "gh pr new -t x -b y",
            "gh pr -R o/r create",
            "cd r && git push -u origin b && gh pr create --title 'It'\\''s'",
            "gh pr create -t x --body \"$(cat <<'EOF'\n## Summary\nIt's `gh pr create`\nEOF\n)\"",
            "url=$(gh pr create --fill); echo \"$url\"",
            "GH_TOKEN= gh pr create --fill 2>&1 | tail -1",
            "env -u GH_TOKEN /opt/homebrew/bin/gh pr create --fill",
            "gtimeout -k 30 60 gh pr create --fill",
            "rtk gh pr create --fill",
            "if gh pr create --fill; then echo ok; fi",
            "bash -lc 'cd r && gh pr create --fill'",
            "timeout 60 sh -c 'gh pr create --fill'",
            "env -u GH_TOKEN A=1 timeout --signal=INT 60 gh pr create --fill",
        ] {
            let output = format!("Warning: 1 uncommitted change\n{URL}\n");
            assert_eq!(numbers(command, &output), [URL], "{command}");
        }
    }

    #[test]
    fn a_command_that_only_quotes_it_opened_nothing() {
        for command in [
            "echo \"gh pr create\"",
            "echo gh pr create",
            "env printf '%s %s %s' gh pr create",
            "git commit -m 'Hook on gh pr create'",
            "cat > open.sh <<'EOF'\ngh pr create --fill\nEOF",
            "# gh pr create\ngh pr view --json url -q .url",
            "rg 'gh pr create' docs",
            "gh pr create --dry-run --fill",
            "gh pr view 7 --json url -q .url",
            "gh issue create",
        ] {
            assert!(numbers(command, URL).is_empty(), "{command}");
        }
    }

    #[test]
    fn a_creation_that_failed_opened_nothing() {
        for output in [
            "",
            "pull request create failed: GraphQL: No commits between main and b (createPullRequest)",
            "a pull request for branch \"b\" into branch \"main\" already exists:\nhttps://github.com/o/r/pull/7",
            "remote: Create a pull request for 'b' on GitHub by visiting:\nremote: https://github.com/o/r/pull/new/b",
        ] {
            assert!(
                numbers("gh pr create --fill", output).is_empty(),
                "{output}"
            );
        }
    }

    #[test]
    fn a_url_inside_a_line_is_read_when_none_stands_alone() {
        let command = "url=$(gh pr create --fill); echo \"Opened: $url.\"";
        assert_eq!(numbers(command, &format!("Opened: {URL}.")), [URL]);
        let output = format!("see https://github.com/o/r/pull/1\n{URL}");
        assert_eq!(numbers("git log -1; gh pr create --fill", &output), [URL]);
    }

    #[test]
    fn more_urls_than_creations_are_left_to_a_claim() {
        let output = format!("{URL}\n{URL}\nhttps://github.com/o/r/pull/8\n");
        let none: [&str; 0] = [];
        let after_another = "gh pr view 7 --json url -q .url && gh pr create --fill";
        assert_eq!(numbers(after_another, &output), none);
        let two = "gh pr create -H a --fill && gh pr create -H b --fill";
        assert_eq!(
            numbers(two, &output),
            [URL, "https://github.com/o/r/pull/8"]
        );
    }
}
