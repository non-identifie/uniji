# Protocol changelog

Each break and addition to the Uniji protocol, by protocol version. The
protocol's version is not the daemon's or a client's: it moves only when the wire
does ([extensibility.md](./extensibility.md#capabilities-and-unijis-version)).
While the version is 0.1, a break moves only the patch.

This is the source for the wire's changes. The `uniji-protocol` crate's
changelog, `crates/uniji-protocol/CHANGELOG.md`, lists its Rust API under the
same versions, since the crate's version is the wire's.

## Unreleased

- A server that relays others pushes for their sessions, except for a relayed server that
  advertises `sh.uniji/push` itself ([push.md](./push.md#a-hub)). A client registers as before.
- ACP's unstable `session/rewind` is served at a cursor, with Uniji's `mode` under
  `_meta["sh.uniji/sessionRewind"]`, and `session/fork` takes a `cursorId`. A server
  announces the cursors in `cursors` on `_sh.uniji/session/open` and
  `_sh.uniji/session/page` and as `cursor_update`, and says `session_rewound` to a client
  declaring `session.rewind` ([rewind.md](./rewind.md)). A client that reads none of
  them rewinds with `_sh.uniji/session/rewind` as before, which is leaving.
- A server signs its agents in and out under `capabilities._meta["sh.uniji/auth"]`:
  `_sh.uniji/auth/status`, `_sh.uniji/auth/login` and `_sh.uniji/auth/logout`,
  and `_sh.uniji/auth/changed` on the new `auth` topic, which a client receives
  only once it subscribes ([accounts.md](./accounts.md#an-agents-sign-in)). A
  client that reads none of them signs an agent in where it runs.
- A server lists itself and those it serves under `capabilities._meta["sh.uniji/backends"]`, each
  agent names the one it runs on in `backend`, and `_sh.uniji/backend/changed` carries
  one whose link moved ([servers.md](./servers.md)). A client that reads
  none of them reads every agent as the server's own.
- ACP's `-32004` OVERLOADED is relayed: an agent at capacity refuses a method or
  fails a turn with `-32004` rather than `-31004`
  ([errors.md](./errors.md#-32004-overloaded)). A client that does not know it
  reads a generic refusal.
- A session's summary carries `backgroundPaused`, how many of `background` are
  paused, absent at zero
  ([session-state.md](./session-state.md#background-and-unread)). A client
  that does not read it words paused work as running.
- A typed `failure` carries `resetsAt`, when the limit that refused the turn
  resets, absent when the agent gives none
  ([transcript.md](./transcript.md#typed-failures)). A client that does not read
  it draws the failure as before.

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
