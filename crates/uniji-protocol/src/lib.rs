//! Wire types for the Uniji protocol, an extension of the
//! [Agent Client Protocol](https://agentclientprotocol.com).
//!
//! Every message is one JSON-RPC 2.0 value per line, carried in an
//! [`Envelope`]. A refusal is an [`RpcError`], whose `code` comes from
//! [`error_code`].
//!
//! The wire is the contract. This crate's Rust API carries no stability promise:
//! a release may change a type's fields, constructors or module while the bytes it
//! reads and writes stay the same.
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
pub mod directory;
pub mod elicitation;
pub mod entry;
pub mod envelope;
pub mod event;
pub mod file;
pub mod file_link;
pub mod initialize;
pub mod meta;
pub mod method;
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
pub mod tool_call;
pub mod update;
pub mod version;

pub use agent_client_protocol_schema::IndexMap;
pub use envelope::{
    Envelope, JSONRPC_VERSION, NoDefault, RequestId, ResponsePayload, RpcError, TooLarge,
    TooLargeOf, error_code,
};
