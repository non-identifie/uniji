//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod asks;
mod backends;
mod background;
mod commands;
mod composer;
mod controls;
mod daemon;
mod fork_rewind;
mod frames;
mod list;
mod new_session;
mod reading;
mod reconnect;
mod row_actions;
mod shell;
mod support;
mod told;
mod transcript;
mod turn;
mod usage;
mod walk;
