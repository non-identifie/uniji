//! What the daemon and the servers beside it log, and where.

/// `RUST_LOG`, or warnings and errors when it is unset: the services run under
/// launchd, where nobody sets it.
#[must_use]
pub fn log_filter() -> tracing_subscriber::EnvFilter {
    tracing_subscriber::EnvFilter::builder()
        .with_default_directive(tracing_subscriber::filter::LevelFilter::WARN.into())
        .from_env_lossy()
}

/// Logs to standard error what [`log_filter`] passes, less the lines of the MCP client and of the
/// WebSocket library, which may hold a server's secrets. What a failed hook printed on standard
/// error is logged.
pub fn start_logging() {
    use tracing_subscriber::util::SubscriberInitExt as _;

    logging_to(log_filter(), std::io::stderr).init();
}

/// What [`start_logging`] sets up, with `filter` and `writer` of the caller's.
#[doc(hidden)]
pub fn logging_to<W>(
    filter: tracing_subscriber::EnvFilter,
    writer: W,
) -> impl tracing::Subscriber + Send + Sync
where
    W: for<'a> tracing_subscriber::fmt::MakeWriter<'a> + Send + Sync + 'static,
{
    use tracing_subscriber::layer::SubscriberExt as _;

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(writer)
        .finish()
        .with(tracing_subscriber::filter::filter_fn(may_log))
}

/// tungstenite logs each upgrade request, whose URL may carry a host's token.
fn may_log(event: &tracing::Metadata<'_>) -> bool {
    uniji_daemon::hooks::may_log(event) && !event.target().starts_with("tungstenite")
}
