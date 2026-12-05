//! A draft handed to the person's editor, and read back once it exits.

use std::ffi::OsString;
use std::fs::{self, OpenOptions};
use std::io::{self, Write as _};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::PathBuf;
use std::process::Command;
use std::sync::atomic::{AtomicU64, Ordering};

static OPENED: AtomicU64 = AtomicU64::new(0);

/// `$VISUAL`, else `$EDITOR`, else `vi`, as a line a shell reads: it may hold
/// the editor's own arguments.
pub(crate) fn command() -> OsString {
    ["VISUAL", "EDITOR"]
        .into_iter()
        .filter_map(std::env::var_os)
        .find(|named| !named.is_empty())
        .unwrap_or_else(|| "vi".into())
}

/// Runs `editor` on a file holding `draft`, on the terminal this process has,
/// and returns what the file holds once it exits, less the line end an editor
/// closes a file with.
///
/// # Errors
///
/// When the file cannot be written or read, when the editor cannot be run, and
/// when it exits with a failure, which keeps the draft as it was.
pub(crate) fn edit(draft: &str, editor: &OsString) -> io::Result<String> {
    let file = Scratch::holding(draft)?;
    let mut line = editor.clone();
    line.push(" \"$1\"");
    let status = Command::new("sh")
        .arg("-c")
        .arg(line)
        .arg("sh")
        .arg(&file.path)
        .status()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "{} ended with {status}",
            editor.to_string_lossy()
        )));
    }
    let saved = fs::read_to_string(&file.path)?;
    Ok(saved.strip_suffix('\n').unwrap_or(&saved).to_string())
}

/// A file only this user reads, removed when dropped.
struct Scratch {
    path: PathBuf,
}

impl Scratch {
    fn holding(text: &str) -> io::Result<Self> {
        let name = format!(
            "uniji-draft-{}-{}.md",
            std::process::id(),
            OPENED.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)?;
        let scratch = Self { path };
        file.write_all(text.as_bytes())?;
        Ok(scratch)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_editor_is_handed_the_draft_and_what_it_saves_is_read_back() {
        let appended = edit("fix the", &"printf ' parser\\n' >>".into()).expect("the editor ran");
        assert_eq!(appended, "fix the parser");

        let untouched = edit("two\nlines\n", &"true".into()).expect("the editor ran");
        assert_eq!(untouched, "two\nlines", "one closing line end is dropped");
    }

    #[test]
    fn an_editor_that_fails_keeps_the_draft() {
        let failed = edit("kept", &"false".into()).expect_err("the editor failed");
        assert!(failed.to_string().contains("false"), "{failed}");
        let missing = edit("kept", &"uniji-no-such-editor".into()).expect_err("no such editor");
        assert!(
            missing.to_string().contains("uniji-no-such-editor"),
            "{missing}"
        );
    }
}
