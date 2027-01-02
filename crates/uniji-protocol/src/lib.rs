//! Wire types for the Uniji protocol, an extension of the
//! [Agent Client Protocol](https://agentclientprotocol.com).
//!
//! The crate owns what goes over the wire and nothing that moves it: every message is
//! one JSON-RPC 2.0 value carried in an [`Envelope`], a refusal is an [`RpcError`]
//! whose `code` comes from [`error_code`], and the method set is named in [`method`]
//! and [`notification`] and typed in [`request::ClientRequest`] and [`event::Event`].
//! Connections, transports and framing belong to `uniji-server`, reaching a daemon to
//! `uniji-client`; [`credential`] is the one transport rule both peers apply. The JSON Schema under `schema/` and the frames under `frames/`, one
//! whole message each with invented values, ship with the crate.
//!
//! # Versions
//!
//! This release holds wire version **0.1.3** of the Uniji protocol, the version a peer
//! reads from `initialize` ([`initialize::protocol_version`]), and the crate's version is
//! that wire version. While it is 0.1, a wire break moves only the patch, and a release
//! that only changes the Rust API keeps the version it had.
//!
//! The wire is the contract. This crate's Rust API carries no stability promise: a
//! release may change a type's fields, constructors or module while the bytes it reads
//! and writes stay the same.
//!
//! # ACP's types
//!
//! The crate re-exports types of
//! [`agent-client-protocol-schema`](https://crates.io/crates/agent-client-protocol-schema),
//! its whole `v2` module as [`entry::v2`] among them, and they are part of its API. While
//! ACP v2 is a draft it requires one exact version of that crate with `unstable_`
//! features on: the types it re-exports are that version's, and another version's types,
//! even in the same build, do not mix with them.
//!
//! # Example
//!
//! ```
//! use uniji_protocol::Envelope;
//!
//! let request = Envelope::request(1, "initialize", serde_json::json!({}));
//! let line = serde_json::to_string(&request).unwrap();
//! assert!(line.contains(r#""jsonrpc":"2.0""#));
//! assert_eq!(serde_json::from_str::<Envelope>(&line).unwrap(), request);
//! ```

pub mod account;
pub mod active;
pub mod archive;
pub mod auth;
pub mod backend;
pub mod credential;
pub mod daemon;
pub mod directory;
pub mod elicitation;
pub mod entry;
pub mod envelope;
pub mod event;
pub mod external_link;
pub mod file;
pub mod file_link;
pub mod initialize;
pub mod meta;
pub mod method;
pub mod mode_risk;
pub mod notification;
pub mod permission;
pub mod prompt;
pub mod push;
pub mod question;
pub mod request;
pub mod sequence;
pub mod session;
pub mod session_mention;
pub mod session_options;
pub mod time;
pub mod tool_call;
pub mod update;
pub mod version;

pub use agent_client_protocol_schema::IndexMap;
pub use envelope::{
    Envelope, JSONRPC_VERSION, NoDefault, RequestId, ResponsePayload, RpcError, TooLarge,
    TooLargeOf, error_code,
};
