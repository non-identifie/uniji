//! The translators are a binary of their own, `uniji-translator`, which the public build
//! leaves out: where this binary finds it.

use std::path::PathBuf;

/// The translators' binary.
pub const PROGRAM: &str = "uniji-translator";

/// `uniji-translator` beside the running executable when it is there, else the bare
/// name, which starting it looks up on `PATH`. Beside first: a launchd job's `PATH`
/// does not hold the directory `uniji` is installed in.
pub fn program() -> PathBuf {
    std::env::current_exe()
        .ok()
        .and_then(|exe| exe.parent().map(|dir| dir.join(PROGRAM)))
        .filter(|beside| beside.is_file())
        .unwrap_or_else(|| PathBuf::from(PROGRAM))
}
