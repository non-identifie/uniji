//! Turning ACP's before-and-after text into the git patch the wire carries.
//!
//! ACP v1 hands over a whole `old_text` and `new_text` per edit; a v2 diff
//! carries a patch. A client that received both texts would have to diff them
//! itself, once per client, so the translation happens in the server's fold.

use std::path::Path;

use similar::TextDiff;
use uniji_protocol::entry::v2;

/// How many unchanged lines to keep either side of a change.
///
/// Three, the same as `diff -u`'s default: enough to place a hunk in a file a
/// reader has open, and few enough that a small edit to a large file does not
/// arrive as the file.
const CONTEXT_LINES: usize = 3;

/// The ACP v2 diff for one file's before-and-after text, as a git patch.
///
/// `path` is absolute. A file with no `old_text` is an add; one with any old
/// text, empty included, is a modify.
#[must_use]
pub fn text_diff(path: &Path, old_text: Option<&str>, new_text: &str) -> v2::Diff {
    let hunks = TextDiff::from_lines(old_text.unwrap_or_default(), new_text)
        .unified_diff()
        .context_radius(CONTEXT_LINES)
        .to_string();
    git_diff(path, old_text.is_none(), &hunks)
}

/// The ACP v2 diff for a unified diff an adapter already produced.
///
/// `path` is absolute and is the file the adapter named. Of a diff over several
/// files, the section whose headers name `path`, else the first, is re-headed
/// with the absolute `path` and decides the operation: an add when its `---`
/// header is `/dev/null`. The other sections follow it as sent.
#[must_use]
pub fn unified_diff(path: &Path, unified: &str) -> v2::Diff {
    let sections = file_sections(unified);
    let primary = sections
        .iter()
        .position(|lines| {
            Section::read(lines)
                .named
                .is_some_and(|named| path.ends_with(named))
        })
        .unwrap_or(0);
    let Some(lines) = sections.get(primary) else {
        return git_diff(path, false, "");
    };
    let section = Section::read(lines);
    let others: String = sections
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != primary)
        .map(|(_, lines)| lines.concat())
        .collect();
    git_diff(path, section.created, &(section.hunks + &others))
}

struct Section<'a> {
    named: Option<&'a str>,
    created: bool,
    hunks: String,
}

impl<'a> Section<'a> {
    fn read(lines: &[&'a str]) -> Self {
        let first_hunk = lines
            .iter()
            .position(|line| line.starts_with("@@"))
            .unwrap_or(lines.len());
        let body_start = lines[..first_hunk]
            .iter()
            .position(|line| line.starts_with("+++ "))
            .map_or(first_hunk, |plus| plus + 1);
        let (headers, body) = lines.split_at(body_start);
        let header = |marker: &str| {
            headers
                .iter()
                .find_map(|line| line.strip_prefix(marker))
                .and_then(|named| named.split('\t').next())
                .map(str::trim_end)
                .filter(|named| *named != "/dev/null")
        };
        let named = header("+++ ").or_else(|| header("--- ")).map(|named| {
            named
                .strip_prefix("b/")
                .or_else(|| named.strip_prefix("a/"))
                .unwrap_or(named)
        });
        let created = headers.iter().any(|line| {
            line.strip_prefix("--- ")
                .and_then(|from| from.split('\t').next())
                .map(str::trim_end)
                == Some("/dev/null")
        });
        let hunks = if created && body_start < first_hunk {
            creation_hunk(body)
        } else {
            ended(body[first_hunk - body_start..].concat())
        };
        Self {
            named,
            created,
            hunks,
        }
    }
}

fn file_sections(unified: &str) -> Vec<Vec<&str>> {
    let mut sections: Vec<Vec<&str>> = Vec::new();
    for line in unified.split_inclusive('\n') {
        match sections.last_mut() {
            Some(section) if !line.starts_with("diff --git ") => section.push(line),
            _ => sections.push(vec![line]),
        }
    }
    sections
}

/// An apply-patch `*** Add File` section, as an adapter converts it, lists the
/// file's `+` lines with no `@@` header.
fn creation_hunk(body: &[&str]) -> String {
    let lines: Vec<&str> = body
        .iter()
        .copied()
        .filter(|line| line.starts_with('+') || line.starts_with('\\'))
        .collect();
    let added = lines.iter().filter(|line| line.starts_with('+')).count();
    let range = match added {
        0 => return String::new(),
        1 => "1".to_string(),
        _ => format!("1,{added}"),
    };
    ended(format!("@@ -0,0 +{range} @@\n{}", lines.concat()))
}

/// An adapter may trim its preview, leaving the last line unterminated, which a patch reader rejects.
fn ended(mut hunks: String) -> String {
    if !hunks.is_empty() && !hunks.ends_with('\n') {
        hunks.push('\n');
    }
    hunks
}

fn text_change(path: &Path, created: bool) -> v2::DiffChange {
    let change = if created {
        v2::DiffChange::add(path)
    } else {
        v2::DiffChange::modify(path)
    };
    change.file_type(v2::DiffFileType::Text)
}

/// The ACP v2 diff for `hunks`, the body of a unified diff, as a git patch for `path`.
///
/// `created` says the file did not exist before the change, the one thing that
/// makes it an add.
#[must_use]
pub fn git_diff(path: &Path, created: bool, hunks: &str) -> v2::Diff {
    v2::Diff::patch(
        git_patch(path, created, hunks),
        vec![text_change(path, created)],
    )
}

/// The git patch text for `path`; `hunks` is the unified diff's body, from its first `@@` line on.
#[must_use]
pub fn git_patch(path: &Path, created: bool, hunks: &str) -> String {
    let shown = path.display();
    let (mode, from) = if created {
        ("new file mode 100644\n", "/dev/null".to_string())
    } else {
        ("", shown.to_string())
    };
    format!("diff --git {shown} {shown}\n{mode}--- {from}\n+++ {shown}\n{hunks}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use uniji_protocol::entry::v2::DiffChangeOperation;

    fn patch_text(diff: &v2::Diff) -> &str {
        diff.patch.as_ref().map_or("", |patch| patch.text.as_str())
    }

    #[test]
    fn a_modified_file_is_a_git_patch_with_absolute_paths() {
        let diff = text_diff(Path::new("/repo/config.json"), Some("old\n"), "new\n");

        assert_eq!(
            patch_text(&diff),
            "diff --git /repo/config.json /repo/config.json\n--- /repo/config.json\n+++ /repo/config.json\n@@ -1 +1 @@\n-old\n+new\n"
        );
        assert_eq!(
            diff.changes,
            vec![v2::DiffChange::modify("/repo/config.json").file_type(v2::DiffFileType::Text)]
        );
    }

    #[test]
    fn a_created_file_is_an_add_from_dev_null() {
        let diff = text_diff(Path::new("/p"), None, "a\nb\n");

        assert_eq!(
            patch_text(&diff),
            "diff --git /p /p\nnew file mode 100644\n--- /dev/null\n+++ /p\n@@ -0,0 +1,2 @@\n+a\n+b\n"
        );
        assert!(matches!(
            diff.changes[0].operation,
            DiffChangeOperation::Add(_)
        ));
    }

    #[test]
    fn an_overwrite_of_an_empty_file_is_a_modify_from_its_old_content() {
        let diff = text_diff(Path::new("/p"), Some(""), "a\n");

        assert_eq!(
            patch_text(&diff),
            "diff --git /p /p\n--- /p\n+++ /p\n@@ -0,0 +1 @@\n+a\n"
        );
        assert_eq!(
            diff.changes,
            vec![v2::DiffChange::modify("/p").file_type(v2::DiffFileType::Text)]
        );
    }

    #[test]
    fn a_unified_diff_from_line_zero_of_an_existing_file_is_a_modify() {
        let diff = unified_diff(Path::new("/p"), "--- a/p\n+++ b/p\n@@ -0,0 +1 @@\n+a\n");

        assert_eq!(
            patch_text(&diff),
            "diff --git /p /p\n--- /p\n+++ /p\n@@ -0,0 +1 @@\n+a\n"
        );
        assert!(matches!(
            diff.changes[0].operation,
            DiffChangeOperation::Modify(_)
        ));
    }

    #[test]
    fn of_several_files_the_named_one_decides_and_the_others_follow_as_sent() {
        let added = "diff --git a/new.rs b/new.rs\n--- /dev/null\n+++ b/new.rs\n\n";
        let modified = "diff --git a/src/lib.rs b/src/lib.rs\n--- a/src/lib.rs\n+++ b/src/lib.rs\n@@ -1 +1 @@\n-x\n+y\n";
        let deleted =
            "diff --git a/gone.rs b/gone.rs\n--- a/gone.rs\n+++ /dev/null\n@@ -1 +0,0 @@\n-z\n";
        let preview = format!("{added}{modified}{deleted}");

        let created = unified_diff(Path::new("/repo/new.rs"), &preview);
        let edited = unified_diff(Path::new("/repo/src/lib.rs"), &preview);

        assert_eq!(
            patch_text(&created),
            format!(
                "diff --git /repo/new.rs /repo/new.rs\nnew file mode 100644\n--- /dev/null\n+++ /repo/new.rs\n{modified}{deleted}"
            )
        );
        assert_eq!(
            patch_text(&edited),
            format!(
                "diff --git /repo/src/lib.rs /repo/src/lib.rs\n--- /repo/src/lib.rs\n+++ /repo/src/lib.rs\n@@ -1 +1 @@\n-x\n+y\n{added}{deleted}"
            )
        );
        assert!(matches!(
            edited.changes[0].operation,
            DiffChangeOperation::Modify(_)
        ));
    }

    #[test]
    fn a_header_timestamp_does_not_hide_the_named_file() {
        let diff = unified_diff(
            Path::new("/repo/a.rs"),
            "diff --git a/x.rs b/x.rs\n--- a/x.rs\n+++ b/x.rs\n@@ -1 +1 @@\n-q\n+r\n\
             diff --git a/a.rs b/a.rs\n--- /dev/null\t2026-11-29 10:00:00\n+++ b/a.rs\t2026-11-29 10:00:00\n@@ -0,0 +1 @@\n+a\n",
        );

        assert!(matches!(
            diff.changes[0].operation,
            DiffChangeOperation::Add(_)
        ));
    }

    #[test]
    fn a_trimmed_creation_ends_its_last_line() {
        let diff = unified_diff(
            Path::new("/repo/a.rs"),
            "diff --git a/a.rs b/a.rs\n--- /dev/null\n+++ b/a.rs\n+a\n+b",
        );

        assert!(patch_text(&diff).ends_with("@@ -0,0 +1,2 @@\n+a\n+b\n"));
    }

    #[test]
    fn an_added_file_without_a_hunk_header_keeps_its_lines() {
        let diff = unified_diff(
            Path::new("/repo/a.rs"),
            "diff --git a/a.rs b/a.rs\n--- /dev/null\n+++ b/a.rs\n+a\n+b\n",
        );

        assert_eq!(
            patch_text(&diff),
            "diff --git /repo/a.rs /repo/a.rs\nnew file mode 100644\n--- /dev/null\n+++ /repo/a.rs\n@@ -0,0 +1,2 @@\n+a\n+b\n"
        );
        assert!(matches!(
            diff.changes[0].operation,
            DiffChangeOperation::Add(_)
        ));
    }

    #[test]
    fn a_missing_final_newline_is_marked() {
        let diff = text_diff(Path::new("/p"), None, "a\nb");

        assert!(patch_text(&diff).ends_with("+b\n\\ No newline at end of file\n"));
    }

    #[test]
    fn identical_texts_give_a_header_only_patch() {
        let diff = text_diff(Path::new("/p"), Some("a\n"), "a\n");

        assert_eq!(patch_text(&diff), "diff --git /p /p\n--- /p\n+++ /p\n");
    }

    #[test]
    fn a_unified_diff_is_re_headed_with_the_absolute_path() {
        let diff = unified_diff(
            Path::new("/repo/a.rs"),
            "--- a/a.rs\n+++ b/a.rs\n@@ -1 +1 @@\n-x\n+y\n",
        );

        assert_eq!(
            patch_text(&diff),
            "diff --git /repo/a.rs /repo/a.rs\n--- /repo/a.rs\n+++ /repo/a.rs\n@@ -1 +1 @@\n-x\n+y\n"
        );
        assert!(matches!(
            diff.changes[0].operation,
            DiffChangeOperation::Modify(_)
        ));
    }

    #[test]
    fn a_unified_diff_from_nothing_is_an_add() {
        let diff = unified_diff(
            Path::new("/p"),
            "--- /dev/null\n+++ b/p\n@@ -0,0 +1 @@\n+a\n",
        );

        assert_eq!(
            patch_text(&diff),
            "diff --git /p /p\nnew file mode 100644\n--- /dev/null\n+++ /p\n@@ -0,0 +1 @@\n+a\n"
        );
        assert!(matches!(
            diff.changes[0].operation,
            DiffChangeOperation::Add(_)
        ));
    }

    #[test]
    fn distant_edits_give_one_patch_with_two_hunks() {
        let old = (1..=40).fold(String::new(), |text, n| text + &format!("line {n}\n"));
        let new = old
            .replace("line 2\n", "line two\n")
            .replace("line 39\n", "line thirty-nine\n");

        let diff = text_diff(Path::new("/p"), Some(&old), &new);

        assert_eq!(patch_text(&diff).matches("\n@@ ").count(), 2);
    }
}
