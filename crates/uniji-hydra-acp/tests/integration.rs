//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

#[cfg(feature = "testing")]
mod acp_items;
#[cfg(feature = "testing")]
mod agents;
#[cfg(feature = "testing")]
mod attach;
#[cfg(feature = "testing")]
mod cancel;
#[cfg(feature = "testing")]
mod close;
#[cfg(feature = "testing")]
mod config;
mod directory;
#[cfg(feature = "testing")]
mod fork;
#[cfg(feature = "testing")]
mod list;
#[cfg(feature = "testing")]
mod new_session;
#[cfg(feature = "testing")]
mod permission;
#[cfg(feature = "testing")]
mod pipe;
#[cfg(feature = "testing")]
mod prompt;
mod protocol;
mod restart;
mod rewind;
#[cfg(feature = "testing")]
mod rows;
mod session_config;
mod signal;
#[cfg(feature = "testing")]
mod steer;
