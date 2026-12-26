//! What the code under test logs.

#![allow(clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
struct Bytes(Arc<Mutex<Vec<u8>>>);

impl std::io::Write for Bytes {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// This thread's logs, from [`Captured::start`] until it drops.
pub(crate) struct Captured {
    bytes: Bytes,
    _subscribed: tracing::subscriber::DefaultGuard,
    _second_dispatcher: tracing::Dispatch,
}

impl Captured {
    pub(crate) fn start() -> Self {
        let bytes = Bytes::default();
        let writer = bytes.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.clone())
            .finish();
        Self {
            _subscribed: tracing::subscriber::set_default(subscriber),
            // Workaround: while only one dispatcher is registered, a callsite another test's thread
            // reaches first caches that thread's lack of interest; a second one keeps it consulted.
            // https://github.com/tokio-rs/tracing/blob/tracing-core-0.1.37/tracing-core/src/callsite.rs
            _second_dispatcher: tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default()),
            bytes,
        }
    }

    pub(crate) fn log(&self) -> String {
        String::from_utf8(self.bytes.0.lock().unwrap().clone()).unwrap()
    }
}
