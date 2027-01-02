//! Every integration test of this crate as one binary, so a change links one.

#![allow(clippy::expect_used, clippy::unwrap_used)]

mod acp_client_walk;
mod acp_coverage;
mod agent_auth;
mod agent_error;
mod agent_plugin_hooks;
#[cfg(feature = "testing")]
mod agent_title;
mod air_names;
mod archive_guard;
mod archive_tool;
mod async_questions;
mod async_tasks;
mod auth_status;
mod background_subagents;
mod calls;
mod cancel;
mod cancel_forms;
mod client_setup;
mod close;
mod commands_preview;
mod configure;
#[cfg(feature = "testing")]
mod corpus;
#[cfg(feature = "testing")]
mod cursor_models;
mod cursors;
mod declared_setup;
mod directory_listing;
mod effect_order;
#[cfg(feature = "testing")]
mod elicitations;
mod explain;
mod external_links;
#[cfg(feature = "testing")]
mod fetch;
#[cfg(feature = "testing")]
mod file_links;
#[cfg(feature = "testing")]
mod finish_notice;
mod fixture_fork;
#[cfg(feature = "testing")]
mod fixture_rewind;
#[cfg(feature = "testing")]
mod fork;
#[cfg(feature = "testing")]
mod format_version;
mod hooks;
mod hub;
mod legacy_replay;
mod lifecycle;
mod mark;
mod mcp_tool_hooks;
mod message_hops;
#[cfg(feature = "testing")]
mod mode_escalation;
mod named_sender;
mod needs_user_tool;
mod no_adapter;
mod no_registry_at_start;
mod page;
#[cfg(feature = "testing")]
mod permissions;
mod post_archive;
mod post_worktree_create;
mod pre_acp_replay;
#[cfg(feature = "testing")]
mod prompt_and_start_hooks;
mod prompt_content;
mod prompt_insertion;
mod prompt_key;
mod prompt_suggestions;
#[cfg(feature = "testing")]
mod push;
#[cfg(feature = "testing")]
mod push_relayed;
mod queued_prompt;
mod reattach;
mod relayed_attention;
mod relayed_tools;
mod request_starves_events;
mod restart;
mod rewind;
mod rewind_files;
mod self_attach;
mod self_list_close;
mod self_send;
mod session_activity;
#[cfg(feature = "testing")]
mod session_config;
mod session_cwd;
mod session_diff;
mod session_failure;
mod session_mentions;
mod session_meta;
#[cfg(feature = "testing")]
mod session_options;
mod session_parent;
#[cfg(feature = "testing")]
mod session_references;
#[cfg(feature = "testing")]
mod session_repo;
mod session_restore;
mod session_title;
mod set_parent;
mod shim_check;
mod side_chat;
mod side_chat_tie;
mod socket_handshake;
mod stalled_client;
mod start_self;
#[cfg(feature = "testing")]
mod steer;
mod subagent_sessions;
mod support;
mod system_prompt;
mod terminal_cancel;
#[cfg(feature = "testing")]
mod title_request;
mod tool_hooks;
mod unprompted_turn;
#[cfg(unix)]
mod worktree_removal;
