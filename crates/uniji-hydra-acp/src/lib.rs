//! A Uniji protocol server in front of a hydra-acp daemon.
//!
//! hydra-acp runs ACP agents behind a WebSocket and a REST API of its own. This
//! crate attaches to it, folds what its sessions send into Uniji transcripts, and
//! answers through `uniji-server`'s `Backend`, so a Uniji client reaches hydra's
//! sessions. [`open_pipe`] runs the translator in the caller's process, serving one
//! client over a pair of channels; [`Hub`] is the translator itself, for a server
//! that serves it over a socket with `uniji-server`'s `serve`.
//!
//! It is an example of a translator built on `uniji-server`, not a promised API: the
//! wire is the contract, and this crate's Rust API, like `uniji-server`'s, may
//! change in any release.
//!
//! ```
//! let runtime = tokio::runtime::Builder::new_current_thread()
//!     .enable_all()
//!     .build()?;
//! let nothing_listening = "ws://127.0.0.1:9/acp";
//! let refused = runtime.block_on(uniji_hydra_acp::open_pipe(nothing_listening, "token"));
//! assert!(refused.is_err());
//! # Ok::<(), std::io::Error>(())
//! ```

mod agents;
mod archive;
mod backend;
mod fork;
mod hub;
mod list;
mod pipe;
mod rest;
mod signal;
#[cfg(test)]
mod snapshot;
#[cfg(feature = "testing")]
pub mod testing;
mod transcript;
mod upstream;
pub mod version;

pub use hub::{ArchiveChanged, Archived, Hub};
pub use pipe::{Pipe, open_pipe, open_pipe_archived};
pub use uniji_server::pipe::{Delivery, OpenError, PipeClosed};
pub use upstream::{Liveness, Refused, Unreachable};
