//! A daemon's WebSocket listener, for a client crate's tests.

use std::net::SocketAddr;
use std::sync::Arc;

use anyhow::Result;
use uniji_server::devices::{DEVICES_FILE, DeviceStore};

use crate::adapter::AdapterRunner;
use crate::state::SharedState;

/// A daemon with one stub adapter, serving its WebSocket listener on a free
/// loopback port until dropped.
#[derive(Debug)]
pub struct WebSocketDaemon {
    addr: SocketAddr,
    state: Arc<SharedState>,
    devices: Option<DeviceStore>,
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

    /// [`Self::admitting`] in front of a daemon the test already built.
    ///
    /// # Errors
    ///
    /// When the device store or the port cannot be set up.
    pub async fn admitting_to(token: &str, state: Arc<SharedState>) -> Result<Self> {
        Self::serving(Some(token), state).await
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
        Self::serving(token, state).await
    }

    async fn serving(token: Option<&str>, state: Arc<SharedState>) -> Result<Self> {
        let dir = tempfile::tempdir()?;
        let gate = match token {
            Some(token) => {
                let devices = DeviceStore::open(&dir.path().join(DEVICES_FILE))?;
                devices.provision(PAIRED, token)?;
                Some(devices)
            }
            None => None,
        };
        let devices = gate.clone();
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
            devices,
            _dir: dir,
        })
    }

    /// Revokes the device [`Self::admitting`] paired, as `uniji device revoke` does.
    ///
    /// # Errors
    ///
    /// When the listener asks for no token, or the device store cannot be written.
    pub fn revoke(&self) -> Result<()> {
        let devices = self
            .devices
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("this listener paired no device"))?;
        devices.revoke(PAIRED)?;
        Ok(())
    }

    /// The id the daemon lists itself under in `sh.uniji/backends`.
    #[must_use]
    pub fn own_id(&self) -> &str {
        &self.state.own_id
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

/// The name the paired device is kept under.
const PAIRED: &str = "test";

fn stock_runner() -> AdapterRunner {
    super::plain_stub_runner("stub-session", None)
}

impl Drop for WebSocketDaemon {
    fn drop(&mut self) {
        self.state.shutdown.trigger();
    }
}
