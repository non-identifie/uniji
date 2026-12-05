# uniji-protocol

Wire types for the Uniji protocol, an extension of the
[Agent Client Protocol](https://agentclientprotocol.com) (ACP).

The crate holds the JSON-RPC 2.0 envelope every message travels in, the
error codes a server answers with, and the method set: the name of each method
and notification, the params and result it carries, and the typed requests
and events both peers decode through. Everything Uniji adds to ACP takes ACP's
extension form: `_sh.uniji/` names and `sh.uniji/` keys in `_meta`.

The checked-in JSON Schema under `schema/` and the canonical frames under
`frames/` ship with the crate: the schema states each payload's shape, and a
frame is a shape fixture, one whole message with invented values.

## Stability

The wire is the contract. The Rust API carries no stability promise: a
release may change a type's fields, constructors or module while the bytes it
reads and writes stay the same.

## ACP's types

The crate re-exports types from
[`agent-client-protocol-schema`](https://crates.io/crates/agent-client-protocol-schema):
its whole `v2` module as `entry::v2`, `ProtocolVersion`, and the ACP types the
`initialize`, `prompt`, `session`, `session_options` and `elicitation` modules
name. They are part of this crate's API.

While ACP v2 is a draft, the crate requires one exact version of that crate,
with `unstable_` features on, since those features may break in a minor ACP
release. A build cannot hold this crate beside a dependency that needs another
version of `agent-client-protocol-schema`: take the release of this crate that
moves to it, or wait for one. Once ACP v2 leaves draft, the requirement becomes
a caret range.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
