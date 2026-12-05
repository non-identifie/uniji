//! A daemon's WebSocket listener, for a client crate's tests.

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;

use anyhow::Result;
use uniji_server::devices::{DEVICES_FILE, DeviceStore};

use crate::adapter::AdapterRunner;
use crate::proxy::TraceLog;
use crate::state::SharedState;

/// A daemon with one stub adapter, serving its WebSocket listener on a free
/// loopback port until dropped.
#[derive(Debug)]
pub struct WebSocketDaemon {
    addr: SocketAddr,
    state: Arc<SharedState>,
    _dir: tempfile::TempDir,
}

impl WebSocketDaemon {
    /// A listener that admits only `token`, as a shipped daemon admits the
    /// device it paired.
    ///
    /// # Errors
    ///
    /// When the device store or the port cannot be set up.
    pub async fn admitting(token: &str) -> Result<Self> {
        Self::start(Some(token), stock_runner()).await
    }

    /// A listener that asks for no token, as `uniji fixtures` serves.
    ///
    /// # Errors
    ///
    /// When the port cannot be bound.
    pub async fn asking_none() -> Result<Self> {
        Self::start(None, stock_runner()).await
    }

    /// [`Self::asking_none`] whose adapter advertises steering, so its sessions
    /// list `capabilities.steer` where the stock stub's do not.
    ///
    /// # Errors
    ///
    /// When the port cannot be bound.
    pub async fn steering() -> Result<Self> {
        let runner = super::steering_stub_runner(
            "stub-session",
            None,
            super::SteerLog::answering(super::SteerAnswer::Injected),
            super::PromptLog::new(),
        );
        Self::start(None, runner).await
    }

    async fn start(token: Option<&str>, runner: AdapterRunner) -> Result<Self> {
        let (state, _events) = super::harness(vec![("stub".to_string(), runner)]);
        let dir = tempfile::tempdir()?;
        let gate = match token {
            Some(token) => {
                let devices = DeviceStore::open(&dir.path().join(DEVICES_FILE))?;
                devices.provision("test", token)?;
                Some(devices)
            }
            None => None,
        };
        let listener = crate::ws::bind(([127, 0, 0, 1], 0).into()).await?;
        let addr = listener.local_addr()?;
        tokio::spawn({
            let state = Arc::clone(&state);
            async move {
                let _ = crate::ws::serve_on(listener, state, gate).await;
            }
        });
        Ok(Self {
            addr,
            state,
            _dir: dir,
        })
    }

    /// Stops the daemon as its supervisor's signal does.
    pub fn stop(&self) {
        self.state.shutdown.trigger();
    }

    /// The `ws://` address the listener answers at.
    pub fn address(&self) -> String {
        format!("ws://{}", self.addr)
    }
}

fn stock_runner() -> AdapterRunner {
    super::stub_runner(
        "stub-session",
        None,
        TraceLog::new(),
        Arc::new(AtomicUsize::new(0)),
    )
}

impl Drop for WebSocketDaemon {
    fn drop(&mut self) {
        self.state.shutdown.trigger();
    }
}
