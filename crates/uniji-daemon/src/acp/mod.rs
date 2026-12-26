//! The daemon's side of an ACP connection: spawning or attaching an adapter, routing each
//! session's commands to it, and folding what it streams back into transcripts and events.

mod agent_session;
mod asks;
mod between_turns;
mod bind;
mod commands;
mod cursor_models;
mod driver;
mod offers;
mod rewind;
mod runner;
mod sink;
mod titles;
mod turn;
mod unknown_updates;

pub(crate) use agent_session::refusal_of;
pub(crate) use asks::ask_person;
#[cfg(test)]
pub(crate) use asks::{raise_elicitation, raise_permission, transcript_of};
#[cfg(any(test, feature = "testing"))]
pub(crate) use cursor_models::{CURSOR_SIGN_IN, ListAvailableModels, ListedModelsReply};
#[cfg(test)]
pub(crate) use driver::{DriverStart, drive_turns, next_prompt};
pub(crate) use driver::{lower_to_v1, record_handed};
#[cfg(any(test, feature = "testing"))]
pub(crate) use runner::run_host_connection;
pub(crate) use runner::{agent_config, run_attached};
pub use runner::{command_runner, command_runners, run_agent_connection, runner_by_name};
pub(crate) use sink::DaemonSink;
#[cfg(test)]
pub(crate) use turn::Inbox;
pub(crate) use turn::TurnGate;

#[cfg(test)]
mod tests;
