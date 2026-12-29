//! A Uniji protocol server in front of an Agent Host Protocol (AHP) host.
//!
//! An AHP host, such as the VS Code agent host, keeps each session's state on
//! a WebSocket channel that every client mirrors. This crate subscribes to it, folds what
//! each new state adds into Uniji transcripts, and answers through `uniji-server`'s
//! `Backend`, so a Uniji client reaches the host's sessions. [`open_pipe`] runs the
//! translator in the caller's process, serving one client over a pair of channels;
//! [`Hub`] is the translator itself.
//!
//! It is an example of a translator built on `uniji-server`, not a promised API: the wire
//! is the contract, and this crate's Rust API, like `uniji-server`'s, may change in any
//! release.
//!
//! ```
//! let runtime = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?;
//! let nothing_listening = uniji_ahp::Login::new("ws://127.0.0.1:9/", "token");
//! let refused = runtime.block_on(uniji_ahp::open_pipe(nothing_listening));
//! assert!(refused.is_err());
//! # Ok::<(), std::io::Error>(())
//! ```

mod backend;
mod connect;
mod files;
mod fork;
mod hub;
mod links;
mod list;
mod live;
mod options;
mod pipe;
mod question;
mod reader;
mod terminal;
mod translate;
mod usage;
pub mod vscode;
mod workers;
mod ws;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use connect::{Error, KNOWN_VERSION, Login, with_path};
pub use hub::Hub;
pub use pipe::{open_pipe, open_vscode_pipe};
