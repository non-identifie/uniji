//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod asks;
mod auth;
mod background;
mod commands;
mod common;
mod directories;
mod features;
mod file_links;
mod fork_rewind;
mod lifecycle;
mod list;
mod media;
mod new_session;
mod prompt_key;
mod protocol;
mod read_state;
mod session_config;
mod turns;
mod upstream_link;
mod version;
