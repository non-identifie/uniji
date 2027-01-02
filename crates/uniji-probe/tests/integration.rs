//! The live probes, one binary: `cargo test -p uniji-probe --test integration <probe>::`.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod ahp_upgrade_probe;
mod daemon;
mod hermes_upgrade_probe;
mod hydra_config_probe;
mod hydra_upgrade_probe;
mod opencode_upgrade_probe;
mod paseo_config_probe;
mod paseo_replay;
mod paseo_upgrade_probe;
mod scenario;
mod scenarios;
mod support;
