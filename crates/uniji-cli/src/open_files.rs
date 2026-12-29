//! How many files the daemon may hold open.

use rustix::process::{Resource, Rlimit, getrlimit, setrlimit};

/// macOS's `OPEN_MAX`, which its setrlimit(2) says to cap the soft limit at.
const WANTED: u64 = 10_240;

/// Raises the soft limit, which launchd sets to 256: each child the daemon starts holds three
/// pipes or more.
pub(crate) fn raise_limit() {
    let Rlimit { current, maximum } = getrlimit(Resource::Nofile);
    let wanted = maximum.map_or(WANTED, |hard| hard.min(WANTED));
    if current.is_none_or(|soft| soft >= wanted) {
        return;
    }
    let raised = Rlimit {
        current: Some(wanted),
        maximum,
    };
    if let Err(error) = setrlimit(Resource::Nofile, raised) {
        tracing::warn!("the daemon keeps its limit of {current:?} open files: {error}");
    }
}
