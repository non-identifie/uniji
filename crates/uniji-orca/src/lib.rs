//! A Uniji protocol server in front of an Orca host's paired-runtime socket.
//!
//! Orca's host, its desktop app or `orca serve`, serves paired clients over plain WebSocket,
//! end-to-end encrypted with its own E2EE v2 and spoken in its own request envelopes. This crate
//! pairs as a runtime client from an `orca://pair` link, refuses a host outside the protocol range
//! and capabilities it was read against, and lists the host's chat sessions through
//! `uniji-server`'s `Backend`, which [`open_pipe`] serves to a client in the same process, follows
//! each session's journal into a transcript, and sends, cancels and creates through Orca's write
//! envelope, forks and rewinds a chat, answers its approvals and questions, and reads and sets its
//! options.
//!
//! It is not built by the Orca team and is not affiliated with them in any way. Its Rust API, like
//! `uniji-server`'s, may change in any release.

mod actions;
mod answer;
mod asks;
mod backend;
mod bots;
mod calls;
mod capabilities;
mod client;
mod client_events;
mod commands;
mod context;
mod e2ee;
mod failures;
mod files;
mod follow;
mod fork;
mod hub;
mod journal;
mod link;
mod list;
#[cfg(test)]
mod live;
mod marks;
mod media;
mod options;
mod pairing;
mod pipe;
mod quiet;
mod rewind;
mod settings;
mod tabs;
mod teardown;
mod tools;
pub mod version;
mod worktrees;
mod write;

#[cfg(any(test, feature = "testing"))]
pub mod testing;

pub use capabilities::{CLIENT_CAPABILITIES, ClientCapability};
pub use client::ConnectError;
pub use hub::Hub;
pub use link::PAIR_AGAIN;
pub use pairing::{Pairing, PairingError};
pub use pipe::open_pipe;
