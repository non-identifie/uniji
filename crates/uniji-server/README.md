# uniji-server

The half of a Uniji protocol server that does not depend on what backs it.

A server speaks the wire types of
[`uniji-protocol`](https://crates.io/crates/uniji-protocol) to a client and
answers from a backend: an agent runtime of its own, or another program it
translates. Whatever does not depend on that backend lives here, so that every
server holds the same rule once:

- the connection loop, over WebSocket or a byte stream, and the `Backend` trait
  a server implements to answer it;
- the transports and their framing: one message per line or per WebSocket
  message, held to the protocol's message size;
- the listener's credentials: device pairing, device tokens, the listener token
  and the refusal of a credential sent in cleartext;
- the checks a request meets before a backend sees it: working directories,
  uploads, rewinds, forks and push URLs;
- how a transcript is folded from agent updates, and how a session's model
  choices, thinking levels and settings are presented.

## Stability

The wire is the contract. The Rust API carries no stability promise: a
release may change a type's fields, constructors or module while the bytes a
server reads and writes stay the same.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
