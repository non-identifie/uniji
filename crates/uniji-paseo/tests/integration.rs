//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

#[cfg(feature = "testing")]
mod listener_token;
#[cfg(feature = "testing")]
mod pipe_direct;
#[cfg(feature = "testing")]
mod relay;
#[cfg(feature = "testing")]
mod session_diff;
