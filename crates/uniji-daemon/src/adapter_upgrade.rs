//! Whether an adapter host still runs the adapter its command names: an upgrade
//! in place replaces the program behind a command that does not change.

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

/// The file `command` starts, as a host would spawn it: past an `env` and its
/// `NAME=value` words, on the `PATH` it names or the daemon's, symlinks followed.
#[must_use]
pub fn adapter_executable(command: &[String]) -> Option<PathBuf> {
    let (program, path) = program_and_path(command)?;
    let path = path
        .or_else(|| std::env::var_os("PATH"))
        .unwrap_or_default();
    let found = crate::preflight::resolve_program_on(program, &path)?;
    std::fs::canonicalize(found).ok()
}

fn program_and_path(command: &[String]) -> Option<(&str, Option<OsString>)> {
    let first = command.first()?;
    if Path::new(first).file_name().and_then(|name| name.to_str()) != Some("env") {
        return Some((first, None));
    }
    let mut path = None;
    for word in &command[1..] {
        match assignment(word) {
            Some(("PATH", value)) => path = Some(OsString::from(value)),
            Some(_) => {}
            // An `env` option may take a word of its own, so `env` stays the program.
            None if word.starts_with('-') => return Some((first, None)),
            None => return Some((word, path)),
        }
    }
    Some((first, None))
}

fn assignment(word: &str) -> Option<(&str, &str)> {
    word.split_once('=').filter(|(name, _)| {
        !name.is_empty() && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
    })
}

/// When the host at `socket` started: it binds the socket before it spawns
/// its adapter.
#[must_use]
pub fn host_started(socket: &Path) -> Option<SystemTime> {
    std::fs::symlink_metadata(socket).ok()?.modified().ok()
}

/// Whether the file `command` starts was modified after the host at `socket`
/// started, so the adapter that host runs is an older one. `false` when
/// either cannot be read.
#[must_use]
pub fn runs_an_older_adapter(command: &[String], socket: &Path) -> bool {
    let Some(started) = host_started(socket) else {
        return false;
    };
    adapter_executable(command)
        .and_then(|executable| std::fs::metadata(executable).ok()?.modified().ok())
        .is_some_and(|modified| modified > started)
}

#[cfg(test)]
mod tests {
    use std::os::unix::fs::PermissionsExt as _;
    use std::time::Duration;

    use super::*;

    fn words(command: &str) -> Vec<String> {
        shell_words::split(command).expect("a command")
    }

    fn executable(dir: &Path, name: &str) -> PathBuf {
        let path = dir.join(name);
        std::fs::write(&path, "#!/bin/sh\n").expect("written");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("chmod");
        std::fs::canonicalize(path).expect("canonical")
    }

    fn touch(path: &Path, at: SystemTime) {
        std::fs::File::options()
            .write(true)
            .open(path)
            .and_then(|file| file.set_modified(at))
            .expect("touched");
    }

    #[test]
    fn an_env_prefix_and_its_assignments_are_skipped() {
        let dir = tempfile::tempdir().expect("tempdir");
        let program = executable(dir.path(), "agent");
        let command = format!("/usr/bin/env A=1 B=two {} --acp", program.display());
        assert_eq!(adapter_executable(&words(&command)), Some(program));
    }

    #[test]
    fn a_path_assignment_is_where_the_program_is_looked_up() {
        let dir = tempfile::tempdir().expect("tempdir");
        let program = executable(dir.path(), "uniji-test-agent");
        let command = format!(
            "/usr/bin/env PATH={} uniji-test-agent",
            dir.path().display()
        );
        assert_eq!(adapter_executable(&words(&command)), Some(program));
    }

    #[test]
    fn a_symlink_resolves_to_the_file_it_names() {
        let dir = tempfile::tempdir().expect("tempdir");
        let target = executable(dir.path(), "index.js");
        let link = dir.path().join("agent");
        std::os::unix::fs::symlink(&target, &link).expect("linked");
        let command = vec![link.to_string_lossy().into_owned()];
        assert_eq!(adapter_executable(&command), Some(target));
    }

    #[test]
    fn an_env_option_leaves_env_as_the_program() {
        let env = std::fs::canonicalize("/usr/bin/env").expect("env");
        assert_eq!(
            adapter_executable(&words("/usr/bin/env -u X agent")),
            Some(env)
        );
    }

    #[test]
    fn a_program_that_does_not_resolve_has_no_executable() {
        assert_eq!(
            adapter_executable(&words("/nonexistent/uniji-agent --acp")),
            None
        );
    }

    #[test]
    fn a_program_modified_after_the_host_started_is_newer() {
        let dir = tempfile::tempdir().expect("tempdir");
        let program = executable(dir.path(), "agent");
        let socket = dir.path().join("agent.1.sock");
        std::fs::write(&socket, "").expect("the socket stands in");
        let now = SystemTime::now();
        touch(&socket, now);
        let command = vec![program.to_string_lossy().into_owned()];

        touch(&program, now - Duration::from_secs(60));
        assert!(!runs_an_older_adapter(&command, &socket));

        touch(&program, now + Duration::from_secs(1));
        assert!(runs_an_older_adapter(&command, &socket));

        assert!(!runs_an_older_adapter(
            &command,
            &dir.path().join("gone.sock")
        ));
    }
}
