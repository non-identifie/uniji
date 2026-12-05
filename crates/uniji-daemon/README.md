# uniji-daemon

A daemon that runs ACP agents and serves the Uniji protocol to clients.

It starts each agent through its ACP adapter, under an adapter host that outlives the
daemon, so a restart hands a running turn to the next daemon instead of ending it. A
client speaks the wire types of
[`uniji-protocol`](https://crates.io/crates/uniji-protocol) over a Unix socket, or over
WebSocket when the daemon is given an address; the connection loop and the request checks
are [`uniji-server`](https://crates.io/crates/uniji-server)'s.

- `run`, the whole daemon, which a binary wraps;
- sessions and their transcripts, kept on disk and restored, with their agents
  re-attached, on the next start;
- what only a daemon running the agents itself can serve: background work, push,
  worktrees, file upload and fetch, fork and rewind;
- a `testing` feature with in-process stub agents and daemon harnesses, for a test to
  drive the daemon without starting an agent.

## Stability

The wire is the contract. The Rust API carries no stability promise: a release may
change a type's fields, constructors or module while the bytes a client reads and writes
stay the same.

## Licence

Licensed under either of the Apache License, Version 2.0 or the MIT licence,
at your option.
