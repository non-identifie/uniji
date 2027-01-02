//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod archiving;
mod asks;
mod closing;
mod common;
mod connect;
mod directories;
mod files;
mod forks;
mod lifecycle;
mod links;
mod list;
mod open;
mod options;
mod paging;
mod protocol;
mod questions;
mod results;
mod resume;
mod rewind;
mod sessions;
mod side_chats;
mod signin;
mod subagents;
mod terminals;
mod turns;
mod usage;
mod vscode;
