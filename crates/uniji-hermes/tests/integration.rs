//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod common;

#[cfg(feature = "testing")]
mod archive;
#[cfg(feature = "testing")]
mod bots;
#[cfg(feature = "testing")]
mod cancel;
#[cfg(feature = "testing")]
mod clarify;
mod commands;
mod config;
#[cfg(feature = "testing")]
mod drop;
#[cfg(feature = "testing")]
mod external_links;
#[cfg(feature = "testing")]
mod features;
#[cfg(feature = "testing")]
mod files;
mod fork_rewind;
#[cfg(feature = "testing")]
mod gateway_sessions;
mod lifecycle;
#[cfg(feature = "testing")]
mod list_open;
#[cfg(feature = "testing")]
mod listener_token;
#[cfg(feature = "testing")]
mod marks;
#[cfg(feature = "testing")]
mod older;
#[cfg(feature = "testing")]
mod page;
#[cfg(feature = "testing")]
mod permission;
#[cfg(feature = "testing")]
mod pipe;
#[cfg(feature = "testing")]
mod profiles;
#[cfg(feature = "testing")]
mod prompt;
#[cfg(feature = "testing")]
mod prompt_key;
#[cfg(feature = "testing")]
mod protocol;
mod push;
mod push_ask;
#[cfg(feature = "testing")]
mod relayed_mutations;
mod shared;
#[cfg(feature = "testing")]
mod steer;
#[cfg(feature = "testing")]
mod turns;
#[cfg(feature = "testing")]
mod version;
