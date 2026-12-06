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

## Versions

This release holds wire version **0.1.0** of the Uniji protocol, the version a
peer reads from `initialize`. The crate's version and the wire's move
separately: a release that only changes the Rust API leaves the wire version
where it was.

While the crate is 0.x, a release that breaks its Rust API or the wire bumps
its minor, and any other release bumps its patch. The wire is a 0.x draft too,
where a break bumps the wire's minor and both peers need the same one.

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
