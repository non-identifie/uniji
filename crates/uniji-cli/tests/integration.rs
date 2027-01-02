//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod adapter;
mod adapter_upgrade;
mod backend;
mod client_version;
mod common;

mod config;
mod connect;
mod list;
mod pair;
mod print;
mod reference;
mod relayed_ahp;
mod relayed_vscode;
mod session;
mod session_answer;
mod session_partial;
mod session_verbs;
mod start;
mod tui;
