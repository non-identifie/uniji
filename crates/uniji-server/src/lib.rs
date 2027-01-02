//! The half of a Uniji protocol server that does not depend on what backs it.
//!
//! A server speaks the wire `uniji-protocol` types to a client, and answers from a
//! backend: an agent runtime of its own, or another program it translates. What
//! does not depend on that backend lives here, for every server to share: the
//! connection loop over WebSocket or a byte stream ([`serve`]), the [`Backend`]
//! trait a server implements to answer it, the transports and their framing
//! ([`transport`]), device pairing and the listener's credentials ([`devices`]),
//! the checks a server applies to a request's working directory, uploads and push
//! URLs, how a transcript is folded from agent updates ([`fold`]), and which pieces of a
//! message's text link to files ([`file_links`]) or to another system ([`linkifiers`]).
//!
//! It runs no agent and keeps no session: a backend does, `uniji-daemon` being the
//! one that runs ACP agents itself. The wire types are `uniji-protocol`'s, and the
//! client side of a connection is `uniji-client`'s. Start at [`serve`] and
//! [`Backend`].
//!
//! The wire is the contract. This crate's Rust API carries no stability promise:
//! a release may change a type's fields, constructors or module while the bytes a
//! server reads and writes stay the same.
//!
//! ```
//! use uniji_protocol::{Envelope, RequestId, ResponsePayload};
//! use uniji_server::transport::encode_message;
//!
//! let response = Envelope::Response {
//!     id: Some(RequestId::Number(1)),
//!     payload: ResponsePayload::Result(serde_json::json!({})),
//! };
//! let line = encode_message(&response)?;
//! assert!(!line.contains('\n'));
//! assert_eq!(serde_json::from_str::<Envelope>(&line)?, response);
//! # Ok::<(), anyhow::Error>(())
//! ```
//!
//! [`Backend`]: backend::Backend

pub mod accept;
pub mod accounts;
pub mod agent_path;
pub mod air;
pub mod asks;
pub mod backend;
pub mod bot;
pub mod command_record;
pub mod config;
pub use uniji_protocol::credential;
pub mod cwd;
pub mod default_model;
pub mod delivery;
pub mod devices;
pub mod diff;
pub mod directory;
pub mod effect_order;
pub mod elicitation;
pub mod external_links;
pub mod features;
pub mod fetch;
pub mod file_links;
pub mod fold;
pub mod fork;
pub mod form;
pub mod grants;
pub mod hand_over;
pub mod headline;
pub mod held;
pub mod http;
pub mod levels;
pub mod linkifiers;
pub mod list_feed;
pub mod list_order;
pub mod listener_token;
pub mod model_config;
pub mod model_ladder;
pub mod model_name;
pub mod models;
pub mod offered_agent;
#[cfg(feature = "opentunnel")]
pub mod opentunnel;
pub mod option_changes;
pub mod origin;
pub mod own_turn;
pub mod page;
pub mod pair;
pub mod percent;
pub mod permission;
pub mod pipe;
pub mod placement;
pub mod private_link;
pub mod prompt_text;
pub mod provider_name;
pub mod proxied;
pub mod push_url;
pub mod question_id;
pub mod questions;
pub mod recommended;
pub mod references;
pub mod replay;
pub mod reply_order;
pub mod repo;
pub mod rewind;
pub mod sender;
pub mod serve;
pub mod session_diff;
pub mod shell;
pub mod sink;
pub mod snapshot;
pub mod source;
pub mod starting_values;
pub mod state;
pub mod submissions;
pub mod suggestions;
pub mod sync;
#[cfg(any(test, feature = "testing"))]
pub mod testing;
pub use uniji_protocol::time;
pub mod title;
pub mod tls;
pub mod transcript;
pub mod transport;
pub mod turn;
pub mod upload;
pub mod upstream_link;
pub mod usage;
pub mod version;
pub mod worktree;

pub use cwd::{check_cwd, check_list_sessions};
pub use list_order::most_recent_first;
pub use offered_agent::offered;
pub use time::rfc3339_from_millis;

/// The variable carrying the token that binds the session server to its session.
pub const SESSION_TOKEN_ENV: &str = "UNIJI_SESSION_TOKEN";
