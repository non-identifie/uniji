# Protocol changelog

Each break and addition to the Uniji protocol, by protocol version. The
protocol's version is not the daemon's or a client's: it moves only when the wire
does ([extensibility.md](./extensibility.md#capabilities-and-unijis-version)).
While the version is 0.1, a break moves only the patch.

This is the source for the wire's changes. The `uniji-protocol` crate's
changelog, `crates/uniji-protocol/CHANGELOG.md`, lists its Rust API under the
same versions, since the crate's version is the wire's.

## 0.1.3

- `_sh.uniji/file/fetch` of a `uniji://file/` path serves a PDF, told by its bytes, where it
  answered `-32002` ([files.md](./files.md#reading-a-file-in-a-browsable-root)). A client checks
  `mimeType`, as it does for an image.
- `_sh.uniji/session/references` answers what a session's transcript names or holds, one entry for
  each thing, under `capabilities.session._meta["sh.uniji/references"]`
  ([session-references.md](./session-references.md)). A server without it answers
  `METHOD_NOT_FOUND`, and a client that does not ask is unaffected.
- `_meta["sh.uniji/media"].path` says where an attached file was copied from
  ([transcript.md](./transcript.md#media)).
- A `user_message` and an `agent_message` carry `_meta["sh.uniji/message"].externalLinks`: the
  spans that refer to another system, each with its address, a label and a mark's name
  ([external-links.md](./external-links.md)). A client that reads none shows the text as before.
- `session/resume` on an archived session is refused with `INVALID_PARAMS`, reason
  `sessionArchived`, and leaves it archived
  ([session-setup.md](./session-setup.md#resuming-a-session)). It unarchived the session before. A
  0.1.2 client that brings a session back by a resume is refused: send `session/unarchive`, then
  resume.

## 0.1.2

- `_sh.uniji/session/explain` has a model say what a shell command does, kept on its call as
  `_meta["sh.uniji/toolCall"].explanation`, under the row's `capabilities.explain`
  ([tool-calls.md](./tool-calls.md#explaining-a-command)). It is refused with the new reason
  `explainUnsupported`. A client that reads neither shows the call as before.
- `_sh.uniji/session/diff` answers what a session's worktree changed, under
  `capabilities.session._meta["sh.uniji/diff"]` ([session-diff.md](./session-diff.md)). A
  server without it answers `METHOD_NOT_FOUND`, and a client that does not ask is unaffected.
- The mark `parked` is renamed `set_aside`, on a session's row, in
  `_sh.uniji/session/set_mark` and in the marks `sh.uniji/mark` lists
  ([session-setup.md](./session-setup.md#pinning-or-setting-aside-a-session)). A 0.1.1 peer
  reads `set_aside` as no mark, and its `parked` is refused.
- `_sh.uniji/file/upload` naming a session the server does not list is refused with
  `RESOURCE_NOT_FOUND` ([files.md](./files.md#uploading-a-file)). A client that names its own
  session is unaffected.
- Entry ids and turn numbers rise but need not be contiguous, nor turns start at 0, so a server
  can read a stored transcript from its newest page back
  ([transcript.md](./transcript.md#turns)). A client that only compares them is unaffected.
- A row says it is about to be archived, as `pendingArchive: "armed"` or `"checking"`
  ([session-state.md](./session-state.md#pending-archive)), and
  `_sh.uniji/session/disarm_archive` keeps an armed session
  ([session-setup.md](./session-setup.md#keeping-an-armed-session)), both under
  `capabilities.session._meta["sh.uniji/pendingArchive"]`. A client that reads neither shows
  the row as running, as before.
- `_sh.uniji/session/set_parent` moves a session under another one, or to the top level, under
  `capabilities.session._meta["sh.uniji/parent"]`
  ([session-setup.md](./session-setup.md#moving-a-session)). A client that never sends it reads
  the row's `parent` as before.
- `_sh.uniji/session/dismiss_attention` puts aside what an agent asked of a person, under
  `capabilities.session._meta["sh.uniji/attention"]`
  ([session-setup.md](./session-setup.md#dismissing-a-request)), and a row carries
  `attention`, with optional `details`, beside a `needsUser` an agent or a review raised. A
  client that reads neither shows `needsUser` as before.
- A listed server may carry `away`: it is `down` because it is closed, and nothing is wrong
  ([servers.md](./servers.md#a-listed-server)). A client that does not read it shows the
  server as down.
- `signedOut` no longer always names a `resource`: without one, the agent is signed out where it
  runs, and `detail` says where to sign in ([errors.md](./errors.md)). A client that requires it
  reads the refusal by its code.
- `session/set_title` with no `title` generates one, under
  `capabilities.session._meta["sh.uniji/generateTitle"]`
  ([session-setup.md](./session-setup.md#asking-for-a-title)). It is refused with the new
  reasons `titleRefused`, `titleSuperseded`, `nothingToName` and `sessionAsleep`, and
  `_meta["sh.uniji/sessionSetTitle"].hook` says a hook sent the request, and `propose` asks for
  the title without storing it. A client that reads
  none of it sets titles as before.
- A sub-agent's `settings` and `configOptions` say what it runs on, where they were empty
  ([session-state.md](./session-state.md#sub-agent)). A client that offers options from them
  is refused when it sets one.
- A session whose agent would run none of the hooks the server holds its tool calls to is
  refused with `-31004` reason `hooksNotLoaded`, with `name` and `detail`
  ([errors.md](./errors.md#who-an-error-is-for)). A client that does not know it reads it as
  any unknown reason.
- `session/prompt` answers `-32602` reason `promptDenied`, with `detail`, when a check on the
  server refused the prompt ([errors.md](./errors.md#who-an-error-is-for)). A client that does not
  know it reads it as any unknown reason.
- `optionRefused` carries `confirm` when the agent takes the value only once a person confirms
  it, and `session/set_config_option` sends it back under
  `_meta["sh.uniji/sessionSetConfigOption"]`
  ([session-config-options.md](./session-config-options.md#a-set-the-agent-holds)). A client
  that does not read it shows a refusal, as before.
- `session/new` answers `-31004` reason `signedOut`, with `name`, `resource` and `detail?`, when
  the agent needs a sign-in to a resource the server holds none for
  ([errors.md](./errors.md#who-an-error-is-for)). A client that does not know it reads it as
  any unknown reason.
- `_sh.uniji/agents/changed` carries the whole agent list when it changes while a
  connection stays open ([initialization.md](./initialization.md#when-the-agents-change)).
  A client that does not read it re-reads `_sh.uniji/agent/list`, as before.
- A partial `session/list` names the listed servers whose part is partial in
  `partialBackends`, under `_meta["sh.uniji/sessionList"]`. A client drops a row it leaves
  out unless that row's server, or one it is reached through, is named
  ([session-setup.md](./session-setup.md#applying-a-result)). A client that reads none of
  it keeps every row a partial list leaves out, as before.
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
- `_sh.uniji/file/fetch` of a `uniji://file/` path serves a PNG, JPEG, GIF or WebP image, told
  by its bytes, where it answered `-32002`
  ([files.md](./files.md#reading-a-file-in-a-browsable-root)). A client that reads only text
  checks `mimeType`.
- A row says where its session came from, as `origin: {sessionId, kind}` with `kind` one of
  `started`, `forked` and `subagent` ([session-state.md](./session-state.md#origin)), and a
  fork carries its source as `parent`, where it carried none. A client that does not read
  `origin` draws a fork under its source, as it draws a started session.
- `session/fork` takes `sideChat: {messageId?, selection?}` and makes a side chat, whose agent
  holds the source's history and whose transcript starts empty
  ([fork.md](./fork.md#side-chats)), where `capabilities.fork.sideChat` is `true`. `origin`
  gains the kind `side_chat`, with `messageId` and `selection`
  ([session-state.md](./session-state.md#origin)). A client that knows neither reads the side
  chat as a session with no origin.
- A side chat's row carries `sideChat: {detachable}` while it is tied to its parent
  ([session-state.md](./session-state.md#side-chat)): it is archived, restored and deleted with
  it, and `_sh.uniji/session/set_parent` refuses it. `_sh.uniji/session/detach` ends the tie, and
  is refused with the new reason `notDetachable`
  ([session-setup.md](./session-setup.md#detaching-a-side-chat)). A client that reads neither
  sees its side chats archived and deleted with their parent.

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
