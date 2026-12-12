# Protocol changelog

Each break and addition to the Uniji protocol, by protocol version. The
protocol's version is not the daemon's or a client's: it moves only when the wire
does ([extensibility.md](./extensibility.md#capabilities-and-unijis-version)).
Under 0.x a break moves the minor.

This is the source for the wire's changes. The `uniji-protocol` crate's
changelog, `crates/uniji-protocol/CHANGELOG.md`, lists its Rust API by crate
version, and names the wire version each release holds.

## 0.1.1

- A missing rewind or fork capability is refused with `-32602` and a
  `data.reason`, as a steer is: `rewindUnsupported` for a `mode` the session's
  `capabilities.rewind` does not list, `forkUnsupported` for a fork its
  `capabilities.fork` does not grant. The codes `-31018` and `-31019` are
  retired, and their numbers are never reused.
- `capabilities.session._meta["sh.uniji/firstPrompt"]` and the `prompt` member
  of `_meta["sh.uniji/sessionNew"]` are removed. A session's first prompt is a
  `session/prompt` under an `idempotencyKey`, sent once `session/new` answers.
  A client sent `prompt` only to a server declaring the capability, so no peer
  breaks.
- A session's summary carries `parent`, the id of the session whose agent
  started it, absent when none did
  ([session-state.md](./session-state.md#parent)). A client that does not read
  it draws its sessions flat.
- A session's summary carries `subagent`, true for an agent's own sub-agent,
  which a server lists while it runs or needs its reader and serves through
  `_sh.uniji/session/open` live or ended
  ([session-state.md](./session-state.md#sub-agent)). Its `agent` call on the
  parent carries ACP's `ToolCallContent::session` naming it
  ([tool-calls.md](./tool-calls.md#what-each-kind-carries)). A client that
  does not read `subagent` shows a live sub-agent as a session it cannot
  prompt.

## 0.1.0

The first published draft. Everything the pages in this directory specify is
new in it.
