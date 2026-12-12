//! An advisory check on an adapter command's program.
//!
//! The daemon takes whatever stock ACP adapter it is given, so this must stay
//! *broad*: it never refuses a command for being unrecognised, only for being
//! unresolvable. Its whole job is turning "spawn failed" into a message that
//! names the missing program, the runtime it implies, and one command that
//! fixes it — the difference between a stranger giving up and a stranger
//! installing Node.

use std::path::{Path, PathBuf};

/// Resolve `program` the way a shell would: as a path when it carries a
/// separator, otherwise by searching `PATH`.
#[must_use]
pub fn resolve_program(program: &str) -> Option<PathBuf> {
    if program.contains('/') {
        let candidate = PathBuf::from(program);
        return is_executable(&candidate).then_some(candidate);
    }

    resolve_program_on(program, &std::env::var_os("PATH")?)
}

/// [`resolve_program`], searching `path` rather than the daemon's `PATH`.
#[must_use]
pub fn resolve_program_on(program: &str, path: &std::ffi::OsStr) -> Option<PathBuf> {
    if program.contains('/') {
        let candidate = PathBuf::from(program);
        return is_executable(&candidate).then_some(candidate);
    }
    std::env::split_paths(path)
        .map(|dir| dir.join(program))
        .find(|candidate| is_executable(candidate))
}

#[cfg(unix)]
fn is_executable(candidate: &Path) -> bool {
    use std::os::unix::fs::PermissionsExt as _;

    candidate
        .metadata()
        .is_ok_and(|meta| meta.is_file() && meta.permissions().mode() & 0o111 != 0)
}

#[cfg(not(unix))]
fn is_executable(candidate: &Path) -> bool {
    candidate.is_file()
}

/// The runtime a well-known launcher implies, and the one command that
/// installs it. Deliberately a short table rather than a guess: a wrong
/// install command is worse than none.
fn runtime_hint(program: &str) -> Option<(String, String)> {
    match program {
        "npx" | "node" => Some((
            "Node 22+".to_string(),
            "mise use -g node@22   (or install from https://nodejs.org)".to_string(),
        )),
        "bunx" | "bun" => Some((
            "Bun".to_string(),
            "mise use -g bun   (or see https://bun.sh)".to_string(),
        )),
        "uvx" | "uv" => Some((
            "uv".to_string(),
            "mise use -g uv   (or see https://docs.astral.sh/uv)".to_string(),
        )),
        _ => None,
    }
}

/// The message for a program that could not be resolved.
#[must_use]
pub fn missing_program_message(program: &str) -> String {
    let node_on_path = program == "npx" && resolve_program("node").is_some();
    message_for(program, node_on_path)
}

/// Some distributions package Node without npm (Arch's `nodejs`), so a
/// missing `npx` beside a working `node` is a missing npm, not an old Node.
fn message_for(program: &str, node_on_path: bool) -> String {
    if program == "npx"
        && node_on_path
        && let Some((_, fix)) = runtime_hint(program)
    {
        return format!(
            "agent command {program:?} is not on PATH, though node is: npx ships \
             with npm, which this Node install lacks. Install npm with the system's \
             package manager, or install Node with: {fix}"
        );
    }
    match runtime_hint(program) {
        Some((runtime, fix)) => format!(
            "agent command {program:?} is not on PATH — it needs {runtime}. \
             Install it with: {fix}"
        ),
        None => format!(
            "agent command {program:?} is not on PATH, which a supervised daemon \
             takes from its service, not from a shell profile. Install it, or name \
             it by absolute path: uniji agent add ID --replace --command '/path/to/{program} …'"
        ),
    }
}

/// Check an already-split adapter command. `Ok(())` for anything resolvable —
/// including adapters this build has never heard of, which is what keeps the
/// check advisory rather than an allow-list.
///
/// # Errors
///
/// Returns the [`missing_program_message`] when the command's program does not
/// resolve.
pub fn check(command_parts: &[String]) -> Result<(), String> {
    let Some(program) = command_parts.first() else {
        return Ok(());
    };
    if resolve_program(program).is_some() {
        return Ok(());
    }
    Err(missing_program_message(program))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A program carrying a path separator is checked as a path, not searched
    /// on PATH.
    #[test]
    fn an_absolute_program_that_does_not_exist_is_missing() {
        assert!(resolve_program("/definitely/not/here/no-such-adapter").is_none());
    }

    #[test]
    fn a_program_on_path_resolves() {
        // `sh` is on PATH on every platform this daemon runs on.
        assert!(resolve_program("sh").is_some());
    }

    #[test]
    fn a_program_not_on_path_does_not_resolve() {
        assert!(resolve_program("definitely-not-a-real-program").is_none());
    }

    /// The message has to name the missing program, the runtime it implies,
    /// and one command that fixes it — eyeballing it is not the bar.
    #[test]
    fn the_npx_message_names_the_runtime_and_a_fix() {
        let message = message_for("npx", false);
        assert!(message.contains("npx"), "names the program: {message}");
        assert!(message.contains("Node"), "names the runtime: {message}");
        assert!(
            message.contains("mise use -g node@22"),
            "offers a fix: {message}"
        );
    }

    #[test]
    fn npx_missing_beside_node_names_npm() {
        let message = message_for("npx", true);
        assert!(message.contains("npx"), "names the program: {message}");
        assert!(message.contains("npm"), "names what is missing: {message}");
        assert!(
            !message.contains("needs Node 22+"),
            "does not blame the Node version: {message}"
        );
    }

    #[test]
    fn npx_missing_without_node_keeps_the_node_message() {
        assert_eq!(
            message_for("npx", false),
            "agent command \"npx\" is not on PATH — it needs Node 22+. \
             Install it with: mise use -g node@22   (or install from https://nodejs.org)"
        );
    }

    #[test]
    fn the_bunx_message_names_bun() {
        let message = missing_program_message("bunx");
        assert!(message.contains("Bun"), "names the runtime: {message}");
    }

    /// Broad, not Node-shaped: an adapter this build has never heard of still
    /// gets a useful message rather than nothing.
    #[test]
    fn an_unknown_program_still_gets_a_message_naming_it() {
        let message = missing_program_message("goose-acp");
        assert!(
            message.contains("goose-acp"),
            "names the program: {message}"
        );
        assert!(message.contains("PATH"), "says what failed: {message}");
    }

    /// Advisory, never blocking: a resolvable command this build does not
    /// recognise passes the check untouched.
    #[test]
    fn check_passes_an_unrecognised_but_resolvable_command() {
        assert!(check(&["sh".to_string(), "-c".to_string(), "true".to_string()]).is_ok());
    }

    #[test]
    fn check_rejects_a_missing_program_with_its_message() {
        let error = check(&["definitely-not-a-real-program".to_string()])
            .expect_err("a missing program should fail the check");
        assert!(error.contains("definitely-not-a-real-program"));
    }

    #[test]
    fn check_passes_an_empty_command_to_the_caller_unchanged() {
        // Emptiness is `agent_config`'s error to raise, not the
        // preflight's — it must not invent a second message for it.
        assert!(check(&[]).is_ok());
    }
}
