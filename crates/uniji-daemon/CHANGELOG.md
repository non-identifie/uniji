# Changelog

## Unreleased

- `shim::Agent::uninstall` deletes a file it leaves with nothing in it, and takes out Codex's trust
  in the hook. `shim::Written::left` says why an entry is still there (**breaking**: a literal names
  it).
- `session_file::replay_file` and `session_file::Replayed` are gone: a resume sends the entries a
  restore built (**breaking**).
- `transport::Landed` is gone: `transport::landed` wraps a stream to count what is read from it
  (**breaking**).
- `DaemonCommand::OpenSession` carries an `OpenAsk` and replaces `NewSession` and `ForkSession`,
  which are gone. `ResumeSession` and `RebindRewound` carry a `ResumeTarget` and a `RewoundTarget`
  in place of their fields (**breaking**).
- `_sh.uniji/session/explain` has a model without tools explain a session's shell command, on a
  hidden session deleted once it answers. `[explain]` names its agent and its model.
- `_sh.uniji/self/configure` changes the options of any session for a session's tools. A mode that
  asks less than the caller's waits on the caller's permission card, and nothing changes before it
  is allowed. A relayed server's refusal keeps its `reason` and `confirm`.
- `_sh.uniji/self/needs_user` from a session on a relayed server marks its row for every client
  connected through the daemon, until a dismissal, a person's prompt, a new turn or an archive.
- `[sessions] auto-title` has a title generated for a session nobody has named, once a turn ends.
- `_sh.uniji/self/archive` from a session on a relayed server arms it, and archives it on its server
  once its turn ends normally.
- A start on a relayed server is refused with `hooksNotLoaded` while a `PreToolUse` hook is
  declared, from a session tool or a client.
- A session's row says an archive is armed on its turn, or waits on a guard's check, and a person
  can keep an armed one. `SessionEntry::pending_archive` replaces `archive_armed`, and
  `is_archive_armed` reads it (**breaking**).
- A session's request carries `details`, and a person can dismiss it: the same reason raised
  again shows and pushes nothing until they next write. `SessionEntry::attention` replaces
  `needs_user` and `needs_user_after` (**breaking**).
- A relay token file that cannot be read or decoded is left as it is, and serves no token.
- `_sh.uniji/self/send` to a busy relayed session answers `queued: true` without waiting for its
  turn, and a relayed server that has not listed in time is named in the error.
- `shim`: the hook an agent's own configuration carries, installed, removed and checked, with
  the agent's payloads and answers translated to and from Uniji's. Claude Code is the first.
- `UserPromptSubmit` hooks run on each prompt sent to a session, and may refuse it, replace its
  text or add to it; `SessionStart` hooks run on a session's start, fork and resume, and may send
  the first two a prompt. `Lifecycle::SessionStarted` replaces `SessionCreated`, and is raised for
  a resume too (**breaking**).
- `_sh.uniji/hook/run` runs the `PreToolUse` and `PostToolUse` hooks of the configuration, and the
  `UserPromptSubmit` and `SessionStart` ones of a session it does not host, for a client on the
  daemon's own socket that asks, and `hooks::run_alone` runs them with no daemon.
- A hook's `mcp-tool` is called on a connection the daemon opens to the declared server and keeps
  between calls. Its answer is read as a command's is, and a call that gets none is a failure.
- `session/set_title` with no `title`: the title is a `SessionTitle` hook's answer, else one the
  session's agent writes in a side chat. One an agent or a hook asked for leaves a person's in
  place, and gives way to any title set meanwhile; one a person asked for gives way only to a
  person's.
- `_sh.uniji/self/set_title` takes no `title` too, and then generates one.
- A person's title and a generated one are sent to an agent advertising `sessionCapabilities.title`,
  when set or on the session's next bind. `SessionEntry::title_handle` sends them.
- A `session/set_title` whose title cannot be written to the session file is refused, and
  changes nothing.
- A hook runs with `UNIJI_HOOK`, a token marking what it sends the daemon as a hook's.
- The session file's `renamed` carries `generated` and its `titled` carries `prompt`.
- `wire` is removed: its types are `uniji_protocol::daemon`, so a client reaches the daemon's
  own methods without depending on it (**breaking**).
- `SharedState::relays`: servers set there are relayed on every later connection, through
  `uniji_client::hub`, beside the daemon's own sessions; a daemon relaying none serves as
  before.
- `_sh.uniji/self/attach`: a session hands the person a file, stored as the agent's own media
  and linked in an `agent_message` of its turn, and refused with a message naming why for a
  missing file, anything but a regular file, a file outside the browsable roots or one over
  `media::MAX_FETCH`: `wire::AttachSelfRequest`, `wire::AttachSelfResponse`.
- A claude-agent-acp sub-agent is a session of its own: listed with its `parent` and the
  `subagent` mark while it is live, opened and paged live, ended and across a restart, named by a
  `session` item on its parent's `think` call, and active wherever its root is. It takes no prompt,
  mark or archive, is cancelled only under the agent's `cancel` grant, and a permission it asks
  for is answerable on it and on its parent. The session file's header carries `subagent`.
- `_sh.uniji/self/start` takes `agent` where it took `adapter`, as `session/new` does
  (**breaking**).
- A pushed `_sh.uniji/session/changed` states `running`, `requires_action` or `idle`, read from
  the same source as `state_update`.
- A session takes a prompt, an option change or a cancellation only on a connection it is
  active on, as ACP has it, and `session/resume` binds no agent: the first prompt does, with
  the system prompt, MCP servers and directories the resume named (**breaking**).
- `session/new`'s `unattended` and `_sh.uniji/self/start`'s are kept in the session file's header
  and on the row, and an unattended session never pushes `finished`.
- A `session/resume` with no `replayFrom` sends the session's `state_update`, and its
  `usage_update` when there is a reading, before it answers.
- A turn a restart cut off ends `cancelled`, stored as it is; the session file's
  `_interrupted` spelling is gone, and one already stored is read as written (**breaking**).
- Serves the `_sh.uniji/` and `sh.uniji/` names on the wire, and no longer the `_uniji/` and
  `uniji/` ones; `wire::SESSION_KEY` is `sh.uniji/daemon`. A session file still stores
  `_uniji/` and `uniji/`, and its format version stays 1 (**breaking**).
- `_sh.uniji/self/send`: a session sends a message to another as its next prompt, naming itself as
  the sender, and is answered without waiting for the turn: `wire::SendSelfRequest`,
  `wire::SendSelfResponse`. A prompt naming a sender is refused once 8 have passed between
  sessions since a person last wrote: `message_hops::MESSAGE_HOPS_MAX`.
- A Markdown link's `#fragment` is its file link's `heading`, percent-decoded, as a wikilink's
  `#heading` already was.
- `scripted` is the daemon's own mark, under `_meta["sh.uniji/daemon"]` on `session/new` and on a
  row rather than in the protocol's objects: `wire::SESSION_KEY`, `wire::scripted`,
  `wire::asks_scripted`, `wire::mark_scripted` and `wire::is_scripted` (**breaking**).
- `Host::prompt` takes the `_meta` keys an extension marks the recorded message with, beside
  its sender; a client's prompt sets none of them.
- `_sh.uniji/self/list` and `_sh.uniji/self/close`: every session listed or closed under a bound
  token.
- `wire::ArchiveSelfRequest::session_id`: `_sh.uniji/self/archive` naming another session archives it
  at once; naming the caller arms as before.
- `_sh.uniji/self/start`: a session starts a scripted session on any adapter under the
  daemon's configuration for it, and the new session keeps the caller as `parent` in its
  header and as the summary's `parent`: `wire::StartSelfRequest`.
- `_sh.uniji/subscribe` replays nothing and reports no gap, and `sh.uniji/subscriptions` lists
  `topics` alone. `transcript::replay_from` is `transcript::replay_file`, which reads the whole
  file.
- `_sh.uniji/unsubscribe` is gone: no client called it.
- The daemon: it runs ACP agents under adapter hosts that outlive it, keeps each
  session's transcript on disk, and serves the Uniji protocol over a Unix socket and,
  when given an address, over WebSocket.
- Restoring sessions and re-attaching their agents across a restart.
- Background work, push, worktrees, file upload and fetch, fork and rewind.
- A `testing` feature with in-process stub agents and daemon harnesses, and
  `testing::WebSocketDaemon`, a WebSocket listener for a client crate's tests.
- The Rust API carries no stability promise; the wire does.
- A session `session/new` marks scripted keeps it in its header and reports it on its
  row; a title the session generates for itself ranks between a person's and the
  agent's; a prompt or a steer naming its sending session records it.
- The session's MCP server is `uniji` (was `uniji-session`), with `archive_session`
  (was `archive`), `request_attention`, `rename_session` and `fork_session`.
- A turn a restart cut off ends `_sh.uniji/interrupted` on the wire. The session file still
  holds `_interrupted`.
- The session file still holds `sh.uniji/tool_call`, its role `notice` and `sh.uniji/diff`, and
  `push.json` the event `needs_you`, for what the wire renamed.
- `_sh.uniji/unsubscribe`, and a `gap` that names its reason. `sh.uniji/subscriptions` lists
  `accounts` where `sh.uniji/accounts` is advertised.
- `_sh.uniji/account/list`. Account changes reach only a `client` connection subscribed to
  `accounts`, and nothing is sent after `initialize`.
- `sh.uniji/push` carries the bounds on push bindings, and a refused `_sh.uniji/push/register`
  its reason.
- A client's presence is read on the daemon's clock, and one silent for a minute is absent.
- A prompt delivered as a steer joins the running turn, or opens the next ahead of the queued
  prompts when that turn ends first. `testing::SteerLog::held_by` and `testing::exiting_runner`
  stage one. `Insertion::answered` carries why a steer failed (**breaking**).
- A `session/prompt`'s `idempotencyKey`, kept with its message in the session file, so a retry
  after a restart answers the first `messageId`. `Transcript::lock` answers an `Entries`
  (**breaking**).
