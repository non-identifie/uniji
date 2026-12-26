//! What the daemon and the servers beside it log, and where.

/// `RUST_LOG`, or warnings and errors when it is unset: the services run under
/// launchd, where nobody sets it.
#[must_use]
pub fn log_filter() -> tracing_subscriber::EnvFilter {
    tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing_subscriber::filter::LevelFilter::WARN.into())
        .from_env_lossy()
}

/// Logs to standard error what [`log_filter`] passes, less the MCP client's own lines, which may
/// hold a server's secrets. What a failed hook printed on standard error is logged.
pub fn start_logging() {
    use tracing_subscriber::layer::SubscriberExt as _;
    use tracing_subscriber::util::SubscriberInitExt as _;

    tracing_subscriber::fmt()
        .with_env_filter(log_filter())
        .with_writer(std::io::stderr)
        .finish()
        .with(tracing_subscriber::filter::filter_fn(
            uniji_daemon::hooks::may_log,
        ))
        .init();
}
