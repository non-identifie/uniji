//! Text handed to the person's pager on its standard input.

use std::ffi::OsString;
use std::io::{self, Write as _};
use std::process::{Command, Stdio};

/// `$PAGER`, else `less`, as a line a shell reads: it may hold the pager's own
/// arguments.
pub(crate) fn command() -> OsString {
    std::env::var_os("PAGER")
        .filter(|named| !named.is_empty())
        .unwrap_or_else(|| "less".into())
}

/// Runs `pager` with `text` on its standard input, on the terminal this
/// process has, until it exits.
///
/// # Errors
///
/// When the pager cannot be run, and when it exits with a failure.
pub(crate) fn page(text: &str, pager: &OsString) -> io::Result<()> {
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(pager)
        .stdin(Stdio::piped())
        .spawn()?;
    if let Some(mut input) = child.stdin.take() {
        // A pager left before the end has read what it wanted: the rest is not an error.
        let _ = input.write_all(text.as_bytes());
    }
    let status = child.wait()?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "{} ended with {status}",
            pager.to_string_lossy()
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_pager_reads_the_text_on_its_input() {
        let dir = tempfile::tempdir().expect("a directory");
        let file = dir.path().join("paged");
        let pager = format!("cat > '{}'", file.display());
        page("one\ntwo\n", &pager.into()).expect("the pager ran");
        assert_eq!(std::fs::read_to_string(&file).expect("read"), "one\ntwo\n");
    }

    #[test]
    fn a_pager_that_fails_says_so() {
        let failed = page("text", &"false".into()).expect_err("the pager failed");
        assert!(failed.to_string().contains("false"), "{failed}");
    }
}
