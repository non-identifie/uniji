//! The daemon's side of the Uniji protocol: one connection's state machine, every
//! client verb it answers, and the Unix socket it listens on.

mod agent_tools;
mod answers;
mod bind;
mod cancel;
mod capabilities;
mod close;
mod configure;
mod create;
mod delete;
mod detach;
mod dispatch;
mod history;
mod list;
mod listen;
mod mark;
mod mode_gate;
mod open;
mod options;
mod prompt;
mod push_seed;
mod set_parent;
mod title;

pub(crate) use answers::{respond_elicitation, respond_permission};
pub(crate) use bind::{bind_held, resume};
pub use cancel::cancel_session;
pub(crate) use cancel::{cancel_terminal, cancel_tool_call, stop_turn};
pub(crate) use capabilities::capabilities;
pub(crate) use close::{archive, close, send_if_running, unarchive};
pub(crate) use create::{create_session, cwd_or_own, make_session, validated_cwd};
pub(crate) use delete::delete;
pub(crate) use detach::detach;
pub(crate) use dispatch::encode_result;
pub use dispatch::{handle_daemon_request, handle_request};
pub(crate) use history::{fork, fork_capability, rewind};
pub(crate) use list::{list_directory, list_sessions};
pub(crate) use listen::until_left;
pub use listen::{bind, serve, serve_connection, serve_on};
pub(crate) use mark::set_mark;
pub(crate) use open::{open_session, page_session};
pub(crate) use options::{session_options, set_config_option, take_starting_values};
pub use prompt::Insertion;
pub(crate) use prompt::{
    Origin, Revive, accept_prompt, accept_uploaded_prompt, prompt_fork, recorded,
    refuse_unservable, send_hook_prompt, served_prompt, steer_failure,
};
pub use push_seed::seed_push_with_restored;
pub(crate) use set_parent::set_parent;
pub(crate) use title::{checked_title, generate_title, rename, title_automatically};

#[cfg(test)]
mod tests;
