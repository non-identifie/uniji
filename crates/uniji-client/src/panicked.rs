//! A link's work whose panic is an error its owner hears, rather than a task that vanishes.

use std::any::Any;
use std::panic::AssertUnwindSafe;

use futures::FutureExt as _;

/// What `work` answers, or the first line it panicked with, for a person.
///
/// Whatever `work` shares must stay readable after a panic, as a lock taken past its poison does.
pub(crate) async fn caught<T>(work: impl Future<Output = T>) -> Result<T, String> {
    AssertUnwindSafe(work)
        .catch_unwind()
        .await
        .map_err(|panicked| format!("the link failed unexpectedly: {}", message(&*panicked)))
}

fn message(panicked: &(dyn Any + Send)) -> &str {
    panicked
        .downcast_ref::<String>()
        .map(String::as_str)
        .or_else(|| panicked.downcast_ref::<&str>().copied())
        .and_then(|message| message.trim().lines().next())
        .unwrap_or("no message")
}
