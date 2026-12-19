//! A Uniji protocol server in front of a Hermes Agent dashboard.
//!
//! Hermes serves its sessions over a dashboard's login and a gateway socket. This
//! crate logs in, holds that socket, folds what it sends into Uniji transcripts, and
//! answers through `uniji-server`'s `Backend`, so a Uniji client reaches Hermes'
//! sessions. [`open_pipe`] runs the translator in the caller's process, serving one
//! client over a pair of channels; [`run`] serves it over a socket.
//!
//! It is an example of a translator built on `uniji-server`, not a promised API: the
//! wire is the contract, and this crate's Rust API, like `uniji-server`'s, may
//! change in any release.
//!
//! ```
//! let runtime = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?;
//! let nothing_listening = uniji_hermes::Login {
//!     url: "http://127.0.0.1:9".into(),
//!     username: "operator".into(),
//!     password: "secret".into(),
//! };
//! let refused = runtime.block_on(uniji_hermes::open_pipe(nothing_listening));
//! assert!(refused.is_err());
//! # Ok::<(), std::io::Error>(())
//! ```

mod backend;
pub mod bot;
mod bots;
mod clarify;
mod commands;
mod gateway;
pub mod hub;
mod list;
pub mod login;
mod options;
mod pipe;
mod profiles;
mod shared_session;
#[cfg(test)]
mod snapshot;
mod translate;
pub mod version;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

use std::net::SocketAddr;

use tokio::net::TcpListener;
use uniji_server::listener_token::ListenerToken;

pub use hub::Hub;
pub use login::{Login, LoginError};
pub use pipe::{Resumer, open_pipe, open_pipe_resumable, open_pipe_sharing};
pub use shared_session::SharedSession;
pub use uniji_server::pipe::{Delivery, OpenError, Pipe, PipeClosed};

/// What [`run`] serves, and on what terms.
#[derive(Debug)]
pub struct Config {
    /// The address to listen on.
    pub listen: SocketAddr,
    /// The dashboard to translate for.
    pub login: Login,
    /// The credential a client must present.
    pub token: ListenerToken,
}

/// Serves the Uniji protocol on `config.listen` until the listener fails.
///
/// # Errors
///
/// When the address cannot be bound, the login fails, or the listener fails.
pub async fn run(config: Config) -> anyhow::Result<()> {
    run_on(uniji_server::serve::bind(config.listen).await?, config).await
}

/// Serves on `listener`, already bound, rather than on `config.listen`.
///
/// # Errors
///
/// When the login fails or the listener fails.
pub async fn run_on(listener: TcpListener, config: Config) -> anyhow::Result<()> {
    let hub = Hub::connect(config.login).await?;
    uniji_server::serve::serve_on(listener, hub, Some(config.token)).await
}
