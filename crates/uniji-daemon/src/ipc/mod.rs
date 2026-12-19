//! The daemon's side of the Uniji protocol: one connection's state machine, every
//! client verb it answers, and the Unix socket it listens on.

mod agent_tools;
mod answers;
mod bind;
mod cancel;
mod capabilities;
mod close;
mod create;
mod delete;
mod dispatch;
mod history;
mod list;
mod listen;
mod mark;
mod open;
mod options;
mod prompt;
mod push_seed;
mod title;

pub(crate) use bind::bind_held;
pub use cancel::cancel_session;
pub(crate) use cancel::stop_turn;
pub(crate) use capabilities::capabilities;
pub(crate) use close::{archive, send_if_running};
pub(crate) use create::{make_session, validated_cwd};
pub(crate) use dispatch::encode_result;
pub use dispatch::{handle_daemon_request, handle_request};
pub(crate) use history::fork_capability;
pub use listen::{bind, serve, serve_connection, serve_on};
pub(crate) use listen::{serve_connection_until, until_left};
pub(crate) use open::{open_session, page_session};
pub(crate) use options::take_starting_values;
pub use prompt::Insertion;
pub(crate) use prompt::{
    accept_prompt, prompt_fork, refuse_unservable, served_prompt, steer_failure,
};
pub use push_seed::seed_push_with_restored;

#[cfg(test)]
mod tests;
