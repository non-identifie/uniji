# Session setup

Creating, listing, opening, titling, closing, archiving, resuming and deleting
a session, and stopping the server.

A session is the server's, not the agent's. It has an id the server mints, a
title, the agent it runs on, and a transcript the server keeps. The ACP
session behind it can come and go (released by `session/close`, lost when
the agent's connection ends, or not yet bound after a server restart), and
the session stays in the list throughout. What a session is doing at any
moment is its [session state](./session-state.md#state).

A session is **archived** or not. Closing it stops its agent and leaves it
listed as it was; archiving files it away; unarchiving, or a prompt a person
sends, brings an archived session back; deleting removes it for good. An archived session has
`archivedAt` set, and reads `archived: true` on a server that serves archive
([Archiving a session](#archiving-a-session)). Apart from that, a session is
[active on a connection](#a-session-active-on-a-connection) as ACP has it.

| Method | Section | ACP v2 |
| --- | --- | --- |
| `session/new` | [Creating a session](#creating-a-session) | [`session/new`](https://agentclientprotocol.com/protocol/v2/session-setup#creating-a-session) |
| `session/list` | [Listing sessions](#listing-sessions) | [`session/list`](https://agentclientprotocol.com/protocol/v2/session-list) |
| `_sh.uniji/session/open` | [Opening a session](#opening-a-session) | none |
| `_sh.uniji/session/page` | [Paging a transcript](#paging-a-transcript) | none |
| `session/set_title` | [Setting a session's title](#setting-a-sessions-title) | [`session/set_title`](https://agentclientprotocol.com/protocol/v2/session-titles) |
| `session/close` | [Closing a session](#closing-a-session) | [`session/close`](https://agentclientprotocol.com/protocol/v2/session-setup#closing-active-sessions) |
| `session/archive`, `session/unarchive` | [Archiving a session](#archiving-a-session) | [`session/archive`](https://agentclientprotocol.com/rfds/session-archive) (unstable) |
| `session/resume` | [Resuming a session](#resuming-a-session) | [`session/resume`](https://agentclientprotocol.com/protocol/v2/session-setup#resuming-sessions) |
| `session/delete` | [Deleting a session](#deleting-a-session) | [`session/delete`](https://agentclientprotocol.com/protocol/v2/session-delete) |
| `_sh.uniji/session/mark_read` | [Marking a session read](#marking-a-session-read) | none |
| `_sh.uniji/session/set_mark` | [Pinning or setting aside a session](#pinning-or-setting-aside-a-session) | none |
| `_sh.uniji/session/set_parent` | [Moving a session](#moving-a-session) | none |
| `_sh.uniji/session/detach` | [Detaching a side chat](#detaching-a-side-chat) | none |
| `_sh.uniji/session/dismiss_attention` | [Dismissing a request](#dismissing-a-request) | none |
| `_sh.uniji/session/disarm_archive` | [Keeping an armed session](#keeping-an-armed-session) | none |

Each section opens with the method's member table: every member of its params
and of its result, its type, what an absent member means, and its limit.

Every method on this page requires a connection promoted by `initialize`
([initialization.md](./initialization.md)).

**A superset of ACP here.** Where ACP defines a method, the Uniji protocol's
carries ACP's logic and accepts ACP's params, so every answer is a valid ACP
answer, apart from a row's null `cwd` ([D1](./departures.md#d1)). It asks less than ACP: `cwd` is optional on `session/new`, and ignored
on `session/resume` ([departure D1](./departures.md#d1)). `mcpServers` and
`additionalDirectories` are passed to the agents that take them, or refused
([MCP servers and directories](#mcp-servers-and-directories)). `_sh.uniji/session/open`,
`_sh.uniji/session/page`, `_sh.uniji/session/mark_read`, `_sh.uniji/session/set_mark`,
`_sh.uniji/session/set_parent`, `_sh.uniji/session/detach`, `_sh.uniji/session/dismiss_attention` and
`_sh.uniji/session/disarm_archive` are Uniji's own.

An acknowledgement result is the empty object `{}`, never `null`, so that it can
gain fields without changing its JSON type.

## Capabilities

`session/list`, `session/resume` and `session/close` are baseline, as ACP v2
has them: every server serves them, and no capability gates them. The rest of
this page is gated by `capabilities.session`, in `initialize`'s result, whose
keys are tabled in
[initialization.md](./initialization.md#the-servers-capabilities); the gate of
each method is in [superset.md](./superset.md#methods). A client MUST offer
only what is declared. A server MUST answer a method whose key is absent with
`METHOD_NOT_FOUND` (`-32601`).

## Session ids

A session id is a string the server mints.

- A client MUST treat a session id as opaque. It MUST NOT derive the agent
  or the agent's own session id from it: the agent is
  the row's `_meta["sh.uniji/session"].agent`
  ([session-state.md](./session-state.md#the-row)), and the ACP
  session behind a session can change while its id does not.
- A server MUST keep a session's id for the session's whole life, across a
  close, an archive, a resume, the loss of its agent and a rebind to a
  different ACP session. A server that keeps sessions across a restart MUST
  keep it across the restart too
  ([conformance.md](./conformance.md#what-a-server-keeps)).
- A server MUST NOT mint an id that is already in its session list.

A session id MAY contain `:`. The topic that carries one session's events is
`session:<id>`, split at the first colon only ([subscriptions.md](./subscriptions.md)).

## Binding at a glance

A session is **bound** while an ACP session backs it. Only a bound session can
run a turn.

| Event | Binding | State after | `archivedAt` |
| --- | --- | --- | --- |
| `session/new` | a new ACP session | `idle` | `null` |
| A server restart, on a server that keeps sessions across one | kept when the session's agent outlived the server, otherwise none | the state the agent reports when kept, otherwise `_sh.uniji/asleep` | as persisted |
| `session/close` | released | `_sh.uniji/asleep` | unchanged |
| `session/archive` | released | `_sh.uniji/asleep` | set |
| `session/unarchive` | unchanged: an unbound session stays unbound | unchanged | `null` |
| `session/resume` naming no `configOptions` | unchanged: an unbound session stays unbound | unchanged | `null` |
| `session/resume` naming `configOptions` on an unbound session | bound again | `idle` | `null` |
| `session/resume` whose bind fails | unbound | unchanged | `null`: the resume still answers |
| `session/resume` on an archived session | unbound: the resume is refused | unchanged | unchanged |
| `session/delete` | released, and the session removed | none: the row goes | none |
| The agent's connection ends | lost | `_sh.uniji/lost` | unchanged |
| `session/prompt` or `session/set_config_option` on an unbound session | bound again | `idle`, then `running` for a prompt | `null`: either unarchives an archived session first |

A bind on an existing session keeps its id and appends to its existing
transcript. When the agent's own session id is known, a server SHOULD restore
that session in the directory the session was created in, by whichever of
ACP's `session/load` and `session/resume` the agent serves. Otherwise, or if
the agent refuses, it starts a new ACP session in that directory, and the
agent starts with empty context. Every bind hands the agent the session's
`systemPrompt` ([A system prompt](#a-system-prompt)), and its MCP servers and
roots ([MCP servers and directories](#mcp-servers-and-directories)). If the session's agent is no longer
advertised, a server MUST refuse the bind with `AGENT_UNAVAILABLE`, and MUST
NOT route it to another agent.

`_sh.uniji/session/open`, `_sh.uniji/session/page`, `session/list`, `session/set_title`
and a `session/resume` naming no `configOptions` never bind.

## A session active on a connection

A session is active on a connection as ACP has it
([Session lifecycle](https://agentclientprotocol.com/protocol/v2/session-setup#session-lifecycle)):
from a successful `session/new` or `session/resume` on that connection, or a
successful `session/fork` for the session it answers with, as ACP's draft
lifecycle makes a fork's new session active, until a `session/close`,
`session/archive` or `session/delete` of it on that connection, or the end of
the connection. A refused request changes nothing, and neither does an archive
answered [`checking: true`](#a-guarded-archive), whose session is not archived
yet.

- A `session/prompt`, `session/set_config_option`, `tool_call/cancel` or
  `terminal/cancel` naming a session not active on the connection MUST be
  answered [`RESOURCE_NOT_FOUND`](./errors.md#-32002-resource_not_found)
  (`-32002`) with `data.sessionId`, before the server acts on it.
- A `session/cancel` naming a session not active on the connection changes
  nothing ([cancellation.md](./cancellation.md#sessioncancel)).
- A session may be active on any number of connections at once, as ACP leaves
  to the server. A close, an archive or a delete ends its activity on the
  connection that sent it alone; what it does to the session itself, stopping
  its agent or filing it away, reaches every client.
- The end of a connection ends the activity of its sessions and nothing else:
  their turns run on, and their prompts are kept.
- A connection is asked the permissions and elicitations pending in each
  session active on it, with ACP's requests, and they are withdrawn when the
  session stops being active there
  ([permissions.md](./permissions.md#asking-every-connection)).
- Every other method on this page, and Uniji's own methods naming a session,
  need no activity. [`_sh.uniji/session/open`](#opening-a-session) reads a
  session without making it active.
- Activity is not binding. A resume binds no agent; the first prompt binds it
  ([Binding at a glance](#binding-at-a-glance)), as ACP does not require a
  resume to start the agent's process.

A client resumes a session it did not create on the connection before it
prompts it, sets one of its options or cancels on it.

## Creating a session

```json
{"jsonrpc": "2.0", "id": 3, "method": "session/new",
 "params": {"cwd": "/home/someone/project",
  "_meta": {"sh.uniji/sessionNew": {"agent": "agent-a", "worktree": {}}}}}
```

```json
{"jsonrpc": "2.0", "id": 3, "result": {
  "sessionId": "sess_123",
  "configOptions": [
    {"configId": "model", "name": "Model", "type": "select", "currentValue": "large",
     "options": [{"value": "large", "name": "Large"}, {"value": "fast", "name": "Fast"}]}
  ]
}}
```

| `session/new` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `cwd` | params | string | the server's choice, `sh.uniji/defaultCwd` where advertised | an absolute path to a directory on the server's host |
| `configOptions` | params | array of `InitialSessionConfigOption` | the agent's own values | only with `capabilities.session.options` |
| `systemPrompt` | params | `SystemPrompt` | none | `text` blocks, not empty; a mode in `capabilities.session.systemPrompt` |
| `mcpServers` | params | array of `McpServer` | `[]` | transports in `capabilities.session.mcp`; names unique |
| `additionalDirectories` | params | array of strings | `[]` | absolute paths; only with `capabilities.session.additionalDirectories` |
| `_meta["sh.uniji/sessionNew"]` | params | object | every member absent | [below](#shunijisessionnew) |
| `sessionId` | result | string | required | |
| `configOptions` | result | array of `SessionConfigOption` | `[]` | |
| `availableCommands` | result | array of `AvailableCommand` | `[]` | |

`params` MAY be omitted entirely, and every field in it is optional. ACP v2
requires `cwd`; the Uniji protocol does not, because a client on another
device has no directory on the server's host to name. ACP's `mcpServers` and
`additionalDirectories` reach the session's agent when it takes them, and are
refused otherwise ([MCP servers and directories](#mcp-servers-and-directories)).

ACP's members sit at the root of `params`. Uniji's sit in one object under
`_meta["sh.uniji/sessionNew"]`.

### `sh.uniji/sessionNew`

| `sh.uniji/sessionNew` | Type | Default | Limit |
| --- | --- | --- | --- |
| `agent` | string | the first available agent `sh.uniji/agents` lists | a name `sh.uniji/agents` lists |
| `worktree` | `{}` | absent: the session runs in `cwd` | only with `capabilities.session._meta["sh.uniji/worktree"]` |
| `notify` | boolean | `true` | |
| `unattended` | boolean | `false` | |
| `startKey` | string | absent | 1 to 255 characters |
| `parent` | string | absent | a session id the server holds |

- **`agent`** names one of the agents the server
  advertises in the `sh.uniji/agents` capability ([initialization.md](./initialization.md)).
  Absent, the server MUST use its default agent, the first one advertised, and
  refuses the start with `INVALID_PARAMS`, reason `noDefault` (`what: "agent"`),
  when it has none. A server MUST refuse a name it does not advertise with
  `INVALID_PARAMS` (`-32602`), reason `unknownAgent`, and MUST NOT route the
  session to any other agent instead.
- **`cwd`** is the directory the session runs in. It MUST be an absolute path
  naming a directory that exists on the server's host. A server MUST refuse a
  relative path, a path that does not exist or cannot be read, and a path that
  is not a directory, each with `INVALID_PARAMS`, reason `cwdUnavailable`,
  before it starts any agent. Absent, the server chooses the directory, and
  refuses the start with reason `noDefault` (`what: "cwd"`) when it has none. A
  client picks a `cwd` with
  [`_sh.uniji/directory/list`](./directories.md).
- **`configOptions`** is ACP's, unstable: the values the session starts with, chosen from
  `session/options`' preview. Only a server advertising
  `capabilities.session.options` takes it; see
  [session-config-options.md](./session-config-options.md#starting-values).
- **`systemPrompt`** is ACP's: instructions for the session's agent
  ([A system prompt](#a-system-prompt)).
- **`worktree`**, the empty object `{}`, asks for the session to run in a new
  worktree of the repository holding `cwd`, on a new branch the server names,
  cut from the `HEAD` of the checkout `cwd` is in. The session's `cwd` is then
  the worktree's, and its row's `checkout.worktree` reads `managed`
  ([session-state.md](./session-state.md#checkout)). Only a server
  advertising `capabilities.session._meta["sh.uniji/worktree"]` takes it. Any
  other server MUST refuse it with `INVALID_PARAMS`, reason `noWorktrees`, and
  MUST NOT run the
  session in `cwd` instead: that fallback would put the session on the
  checkout it asked to leave. A server that takes it MUST refuse a `cwd`
  outside a git repository (reason `notARepository`), a repository with no
  commit (`noCommits`) and a worktree it could not make (`worktreeFailed`),
  each with `INVALID_PARAMS`, and create no session.
- **`notify`**, default true, says whether the session may push to a client
  ([push.md](./push.md#notify)). A server that does not push
  ignores it.
- **`unattended`**, default false, starts a session nobody watches until it
  needs a person. Its row then reads `unattended`
  ([session-state.md](./session-state.md#unattended)). A server that does
  not keep it ignores it.
- **`startKey`** names this start, so that asking again cannot make a second
  session ([Reclaiming a start](#reclaiming-a-start)).
- **`parent`** is the id of the session whose agent asks for this one, and
  becomes the row's `parent` and its `origin`, of kind `started`
  ([session-state.md](./session-state.md#origin)).
  A server that keeps parents MUST refuse an id it does not hold with
  `INVALID_PARAMS`, and create no session. A server that does not keep them
  ignores it.

A session's first prompt is a `session/prompt` sent once `session/new` has
answered, under an `idempotencyKey`, so that a client which lost the answer
sends it again without inserting it twice
([Retrying a prompt](./prompt-turn.md#retrying-a-prompt)). A start whose client
is gone before then leaves a session with no prompt.

> **Divergence.** A server whose agent cuts a
> worktree detached runs the session on no branch.

A server asks the agent for a new ACP session in `cwd`, and records the
session before answering: it publishes an `_sh.uniji/session/changed` carrying
the new row on the `sessions` topic
([session-state.md](./session-state.md#_shunijisessionchanged)). An agent is
bound, so the new row states no `state` and reads `idle`. Its `archivedAt` is
`null`, and it carries a title the server chose.

A server MUST NOT answer with a session id it failed to record: a start whose
record cannot be written fails, and creates no session. If the agent cannot be
started, or it refuses the ACP session, the server MUST create no session and
answer `AGENT_UNAVAILABLE` (`-31004`): reason `cannotRun` for an agent that
cannot start, `hooksNotLoaded` for one that would run none of the hooks the server
holds its tool calls to, `signedOut` for one that needs a sign-in to a `resource` the server holds
none for, `noProvider` for a server with no agent it can run, `unreachable`
for one that did not answer, and `agentFailed` for one that refused. Two refusals are relayed instead: an
agent's [`OVERLOADED`](./errors.md#-32004-overloaded) MUST be, and its
[`AUTH_REQUIRED`](./errors.md#-32000-auth_required) MAY be.

The result carries:

- **`sessionId`**: the new session's id.
- **`configOptions`**: the options the agent declared for this session, in
  the agent's own vocabulary ([session-config-options.md](./session-config-options.md)).
  Absent when the agent declared none, which is an ordinary session. A client
  MUST read an absent `configOptions` as empty.
- **`availableCommands`**: the agent's slash commands, ACP's
  `AvailableCommand`s, omitted when it declared none. Each is tagged
  `"type": "command"`; a client reads a `type` it does not know as a plain
  command, by its `name` and `description`. A command runs as prompt
  text, `/name args`
  ([ACP](https://agentclientprotocol.com/protocol/v2/slash-commands#running-commands)).
  The commands are the agent's, so they travel as ACP carries them: later
  changes reach every client as ACP's `available_commands_update`
  ([transcript.md](./transcript.md#entry-kinds)).

### Reclaiming a start

`session/new` runs to completion whether or not its client is still waiting. A
client whose answer never came cannot tell a start that failed from one that
made a session, and asking again would make a second.

A client MAY send `startKey`, a key it minted for this start, to a server
advertising `capabilities.session._meta["sh.uniji/startKey"]`. The key has the
form of ACP's prompt
[`idempotencyKey`](https://agentclientprotocol.com/protocol/v2/prompt-lifecycle#retrying-a-prompt),
which ACP's `session/new` lacks, since ACP classes it as
[duplicating](https://agentclientprotocol.com/protocol/v2/overview#retrying-requests): an opaque, case-sensitive string of 1
to 255 characters, minted when the person asks for the session, as a UUID or
another random value with as much entropy, and never derived from what the
person typed. A server MUST refuse any other value with `INVALID_PARAMS`, and
MUST NOT read it as absent. A server that advertises the capability:

- MUST make one session for a key, and answer every `session/new` under it with
  the same result. A request arriving while the first is still running waits
  for it, on any connection.
- MUST keep making the session after the client that asked has gone.
- MUST answer a refusal to everyone waiting, and then forget the key, so that a
  later request under it tries again.
- MAY forget a key once it holds many, and across a restart. A start repeated
  after its key was forgotten makes a second session.

A key names a start, not its params: the server compares neither, and a request
under a known key is answered with the first one's session whatever else it
asks for. A client MUST mint a new key when it changes what the start asks for.

A server that does not advertise it ignores a `startKey` of that form. A client
MUST NOT repeat a start there on its own: it fails the start with its reason,
and leaves sending again to the person.

### A system prompt

`session/new`, `session/resume` and `session/fork` take ACP's `systemPrompt`,
`{mode, content}`: `mode` is `append` or `override`, and `content` holds `text`
blocks ([Session Setup](https://agentclientprotocol.com/protocol/v2/session-setup)).
Absent and `null` are the same.

- A server that can pass one to its agents advertises
  `capabilities.session.systemPrompt`, with `mode.override` when it can pass that
  mode too. A server that advertises nothing MUST refuse every `systemPrompt`.
- What an agent takes is per session, as its own `session.systemPrompt` says. A
  server MUST refuse a `systemPrompt` the session's agent does not take, a mode
  it does not advertise, an empty `content` and a block other than `text`, each
  with `INVALID_PARAMS`, reason `systemPromptUnsupported`, before it asks the
  agent for anything: nothing is created, resumed or forked.
- Otherwise the agent gets it. A session is bound by whoever prompts it, so the
  server keeps the session's `systemPrompt` and hands it over at every bind
  ([Binding at a glance](#binding-at-a-glance)). A `session/resume` naming one
  replaces it on an unbound session. A `session/fork` naming none starts with the
  source's.
- A bound session keeps the agent it is bound to, so a server MUST refuse a
  `session/resume` naming another `systemPrompt` for a bound session with
  `INVALID_PARAMS`, reason `systemPromptBound`, before it resumes anything. An
  agent that outlived a server restart still holding the session counts as
  bound. Two prompts differing only in `_meta` are the same. Closing the session
  first lets the resume bind with it.

> **Divergence.** A server that does not store a session's `systemPrompt` binds
> a session restored after it restarts without one, until a `session/resume`
> names one again.

### MCP servers and directories

`session/new`, `session/resume` and `session/fork` take ACP's `mcpServers` and
`additionalDirectories` ([Session Setup](https://agentclientprotocol.com/protocol/v2/session-setup#mcp-servers)).
On `session/new` absent is an empty list. On `session/resume` and
`session/fork`, absent and `null` keep the session's own, and a list, empty
included, replaces it.

- A server advertises `capabilities.session.mcp`, with each transport it can
  pass on, and `capabilities.session.additionalDirectories` when it can pass
  roots. A server MUST refuse a transport or a root it does not advertise.
- What an agent takes is per session, as `promptCapabilities` is. A server MUST
  refuse a server whose transport the session's agent does not take with
  `INVALID_PARAMS`, reason `mcpServerUnsupported` (`name`, `transport`), and
  roots it does not take with reason `additionalDirectoriesUnsupported`, before
  it asks the agent for anything: nothing is created, resumed or forked. Neither
  is ever dropped.
- A client's servers are merged with the server's own, those its configuration
  declares included, which come first. A server MUST refuse a name one of its
  own servers holds, or a name given twice, with reason `mcpServerNameTaken`
  (`name`).
- A server's configuration can list roots of its own. They come before the
  client's, and are left out for an agent that takes none, since no client
  asked for them.
- A stdio server's `command` runs on the agent's host, and a root is a path
  there. Each MUST be absolute, or is refused with reason `notAbsolute`.
- A session is bound by whoever prompts it, so the server keeps the session's
  list and hands it over at every bind ([Binding at a glance](#binding-at-a-glance)).
  The list is held in memory only, as its `env` and headers can hold secrets:
  after a server restart the session binds with the server's own servers and
  roots alone, until a `session/resume` names its list again.
- A bound session keeps the agent it is bound to, so a server MUST refuse a
  `session/resume` naming other servers or roots for a bound session with
  `INVALID_PARAMS`, reason `setupBound` (`member`), before it resumes anything.
  An agent that outlived a server restart still holding the session counts as
  bound. Closing the session first lets the resume bind with them.

A `session/options` naming a session reads its options with its own roots, so
one naming other roots is refused with `INVALID_PARAMS`: omitting `sessionId`
previews others. A server that
answers a preview from what an earlier session declared answers none for roots.

The roots a client named for a session are its row's `additionalDirectories`
([session-state.md](./session-state.md#the-row)), without those the server's
configuration lists.

## Listing sessions

```json
{"jsonrpc": "2.0", "id": 4, "method": "session/list",
 "params": {"archived": "exclude"}}
```

```json
{"jsonrpc": "2.0", "id": 4, "result": {
  "sessions": [
    {"sessionId": "sess_123", "title": "Fix the parser", "cwd": "/home/someone/project",
     "_meta": {"sh.uniji/session": {"state": "idle", "archivedAt": null, "...": "..."}}}
  ],
  "_meta": {"sh.uniji/sessionList": {"seq": 17}}
}}
```

| `session/list` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `cwd` | params | string | absent: every directory | an absolute path |
| `archived` | params | `"exclude"`, `"only"`, `"include"` | `"exclude"` | |
| `cursor` | params | string | `null` | absent or `null`: the server issues none |
| `_meta["sh.uniji/sessionList"]` | params | object | every member absent | [below](#shunijisessionlist) |
| `sessions` | result | array of [`SessionInfo`](./session-state.md#the-row) | required | |
| `_meta["sh.uniji/sessionList"]` | result | object | required | [below](#shunijisessionlist) |

### `sh.uniji/sessionList`

| `sh.uniji/sessionList` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `reread` | params | boolean | `false` | |
| `seq` | result | integer | required | 0 or more |
| `partial` | result | boolean | `false` | |
| `partialBackends` | result | array of string | absent | ids in [`sh.uniji/backends`](./servers.md#capability) |

`params` MAY be omitted. `cwd` and `archived` are ACP's and sit at the root;
`reread` is Uniji's and sits under `_meta["sh.uniji/sessionList"]`. `cwd` and
`archived` are filters that narrow the answer together; `reread` says where it
is read from.

- **`cwd`** is ACP's: only sessions whose `cwd` matches it are returned. It
  MUST be an absolute path. Two paths match when they are equal component by
  component: a repeated or trailing `/` and a `.` component make no difference,
  and nothing else is normalised. A server MUST NOT resolve a `..` or a symbolic
  link, fold case, or return a session that works in a directory below it. A
  session whose `cwd` is unknown matches no filter ([D1](./departures.md#d1)).
- **`archived`** is ACP's, unstable
  ([ACP](https://agentclientprotocol.com/rfds/session-archive)), one of
  `"exclude"`, `"only"` or `"include"`. A server MUST refuse any other value
  with `INVALID_PARAMS` (`-32602`), since a list read under another filter is
  not the one asked for.
  - absent, `null` or `"exclude"`: the sessions whose `archivedAt` is `null`;
  - `"only"`: the archived sessions, whose `archivedAt` is set;
  - `"include"`: every session the server holds, whatever its state.
- **`reread`** `true` asks a server that answers from a copy of its agents'
  list to read that list in full before answering, dropping every row the
  agents no longer hold and announcing each change on the `sessions` topic
  as usual. It is what a person's explicit refresh sends, since a copy kept current by
  increments cannot see a session an agent dropped without saying so. A
  server whose list is its own ignores it; one that cannot re-read SHOULD
  answer from its copy rather than fail. A server already reading the whole
  list MAY answer once that read ends instead of starting another. Absent
  means `false`.

A client sends `archived` only to a server that advertises
`capabilities.session.archive`, as ACP has it. On a server that does not, it
sends none: no session there is archived, so the answer is every session the
server holds, and the client offers no archived view.

The rows are [`SessionInfo`](./session-state.md#the-row), ACP's type
of that name with Uniji's members under its `_meta`, most recently active
first, as ACP has it
([ACP](https://agentclientprotocol.com/protocol/v2/session-list)). A session's
activity is its `updatedAt`, when it last recorded a transcript entry, or its
`createdAt` when it has none. Rows active at the same moment come newer
`createdAt` first, then in ascending `sessionId`, so the order is total. A
client that orders rows its own way MAY ignore this one. A search spans every state, so a client searching asks for `"include"`.
The server answers in one page and never issues a cursor, which ACP permits
by omitting `nextCursor`, so a server MUST refuse any non-null `cursor` with
`INVALID_PARAMS`, as ACP has an agent answer a cursor it did not issue
([ACP](https://agentclientprotocol.com/protocol/v2/session-list#pagination)). The result's
`seq` and `partial` are Uniji's, so they sit under its
`_meta["sh.uniji/sessionList"]`.

`partial: true` says the server is still reading its agents' list: the rows
are the ones read so far, and the rest arrive as `_sh.uniji/session/changed`. The server
MAY leave out of those pushes a session that was archived when it read it, since an archive
can be thousands of rows a client has not asked for; a client that wants them asks again
with `reread: true`, as [Applying a result](#applying-a-result) has it. An
answer to `reread: true` is never partial unless the read failed. Absent means
`false`.

`partialBackends` names, by their `id`, the [listed servers](./servers.md) whose
part of a partial list is partial: one still reading, one that failed, or one
not reached that lists its last known rows. Every other listed server's part is
whole. A server that serves its own sessions alone leaves it absent, and so
does one that cannot name a part, and every part is then partial. It is absent
when `partial` is `false`.

`seq` is the `sessions` topic's sequence number that this snapshot reflects.
A server MUST read it together with the rows, so that every
`_sh.uniji/session/changed` or `_sh.uniji/session/deleted` numbered at or below
`seq` is already reflected in them. How a client combines the snapshot with
later pushes is the watermark rule in
[session-state.md](./session-state.md#ordering-the-sessions-topic).

### Applying a result

A client holds one list per **filter**, which is a request's `cwd` and
`archived` together, and applies a result to the list of the filter it asked
for:

| Result | How it applies |
| --- | --- |
| Whole, unfiltered (`include`, no `cwd`) | It replaces the list. A row it leaves out is gone |
| Whole, filtered | It replaces that filter's list. A row it leaves out is one the filter does not admit, or one that is gone: it leaves that list, and no other |
| `partial` | Each of its rows is added, or replaces the row held. A row it leaves out may yet arrive, so a client MUST NOT drop it, and asks again with `reread: true` for a whole result. With `partialBackends`, that holds only for a row whose server, or a server its `via` reaches it through, is named: a row it leaves out of any other server's part is gone |

A client applies a later `_sh.uniji/session/changed` to each list it holds: a row
that list's filter admits is merged into it
([session-state.md](./session-state.md#merging-a-pushed-row)), and one it does
not admit is removed from it.

## Opening a session

```json
{"jsonrpc": "2.0", "id": 5, "method": "_sh.uniji/session/open",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 5, "result": {
  "sessionId": "sess_123",
  "transcript": [
    {"id": 1, "turn": 0, "recordedAt": 1758870000000, "updatedAt": 0,
     "body": {"sessionUpdate": "user_message", "messageId": "msg-1",
              "content": [{"type": "text", "text": "Fix the parser"}]}}
  ],
  "pendingPermissions": [],
  "pendingElicitations": [],
  "state": "running",
  "seq": 212,
  "configOptions": [{"configId": "model", "...": "..."}]
}}
```

| `_sh.uniji/session/open` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `limit` | params | integer | absent: the whole transcript | 1 or more; ignored without `sh.uniji/page` |
| `sessionId` | result | string | required | |
| `transcript` | result | array of `TranscriptEntry` | required | at most `limit` entries |
| `pendingPermissions` | result | array of `_sh.uniji/permission/requested` params | required | |
| `pendingElicitations` | result | array of `_sh.uniji/elicitation/requested` params | required | |
| `state` | result | [`SessionState`](./session-state.md#state) | required | |
| `seq` | result | integer | required | 0 or more |
| `configOptions` | result | array of `SessionConfigOption` | `[]` | |
| `availableCommands` | result | array of `AvailableCommand` | `[]` | |
| `promptSuggestions` | result | array of `PromptSuggestion` | `[]` | |
| `cursors` | result | array of `CursorUpdate` | `[]` | |
| `earlier` | result | integer | absent: `transcript` starts at the head | 1 or more |

`_sh.uniji/session/open` is a read, and Uniji's own method: ACP has no read of
a session that makes it active nowhere. `session/resume` makes it active on
the connection and refuses an archived one, and ACP's `session/load` binds
and replays, while reading a closed or archived session must not wake its
agent, and the server already holds the transcript. It returns the session's **snapshot**: everything
a client needs to show it, taken at one instant. It does not bind an agent,
unarchive a session or change the session's state, and it is served
for a session in any state. A server MUST refuse an unknown `sessionId` with
[`RESOURCE_NOT_FOUND`](./errors.md#-32002-resource_not_found) (`-32002`). A
server MUST send every member below it does not say is omitted, an empty list
included.

- **`transcript`**: every entry the session has recorded, in order
  ([transcript.md](./transcript.md)), or only the newest of them when the
  request carries `limit` ([Paging a transcript](#paging-a-transcript)).
- **`pendingPermissions`**: this session's permission requests still waiting
  for an answer, each in the shape of a live `_sh.uniji/permission/requested`
  ([permissions.md](./permissions.md)). This is how a client that missed the
  notification finds the request.
- **`pendingElicitations`**: the same, for elicitations
  ([elicitation.md](./elicitation.md)).
- **`state`**: the session's [state](./session-state.md#state) right now,
  all five values, as `session/list` answers it. `running` and
  `requires_action` say a turn is in flight, queued ones included. A client MUST
  take this, not its own history, as whether one is.
- **`seq`**: the session topic's sequence number this snapshot reflects. Every
  record numbered at or below it is already in `transcript`. A server MUST
  read it together with the transcript, and MUST NOT write an event above it
  before the reply. A client MUST drop a session event whose `seq` is at or
  below it ([subscriptions.md](./subscriptions.md#reconciling-a-snapshot-with-the-live-stream)).
- **`configOptions`**: the session's configuration options as they stand now,
  omitted when there are none ([session-config-options.md](./session-config-options.md)).
- **`availableCommands`**: the agent's commands as they stand now, omitted
  when there are none, as on [`session/new`](#creating-a-session).
- **`promptSuggestions`**: the prompts the agent suggests sending next, omitted
  when there are none ([prompt-turn.md](./prompt-turn.md#prompt-suggestions)).
- **`cursors`**: ACP's unstable [cursors](./rewind.md#cursors) before the prompts
  of `transcript` a fork or a rewind can cut at, omitted when there are none.
- **`earlier`**: the `before` of the
  [`_sh.uniji/session/page`](#paging-a-transcript) that reads the entries older
  than `transcript`, present only when the request carried `limit` and such
  entries exist.

A [sub-agent's](./session-state.md#sub-agent) session opens like any other,
while it runs and after it ended, and after a server restart, whether or not
`session/list` still lists it. Its `transcript` opens on the `session_message`
its parent delegated with, and ends on its turn's end once it ended. Its
`pendingPermissions` and `pendingElicitations` carry the requests it asked for,
which its parent's carry too. Its `configOptions` say what it runs on, when the
agent reports it, and its `availableCommands` and `promptSuggestions` are
omitted.

### Paging a transcript

A long session's transcript runs to thousands of entries, and a client shows
the newest first. A server that declares `capabilities.session._meta["sh.uniji/page"]`
serves it in pages, newest first: `_sh.uniji/session/open` with `limit` answers
at most `limit` of the newest entries, and `_sh.uniji/session/page` answers the page before them,
until the transcript's head.

```json
{"jsonrpc": "2.0", "id": 6, "method": "_sh.uniji/session/open",
 "params": {"sessionId": "sess_123", "limit": 200}}
```

```json
{"jsonrpc": "2.0", "id": 6, "result": {
  "sessionId": "sess_123",
  "transcript": [{"id": 1701, "...": "..."}, {"id": 1900, "...": "..."}],
  "earlier": 1701,
  "...": "..."
}}
```

```json
{"jsonrpc": "2.0", "id": 7, "method": "_sh.uniji/session/page",
 "params": {"sessionId": "sess_123", "before": 1701, "limit": 200}}
```

```json
{"jsonrpc": "2.0", "id": 7, "result": {
  "sessionId": "sess_123",
  "transcript": [{"id": 1501, "...": "..."}, {"id": 1700, "...": "..."}],
  "earlier": 1501,
  "seq": 212
}}
```

| `_sh.uniji/session/page` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `before` | params | integer | required | 0 or more |
| `limit` | params | integer | required | 1 or more |
| `sessionId` | result | string | required | |
| `transcript` | result | array of `TranscriptEntry` | required | at most `limit` entries |
| `cursors` | result | array of `CursorUpdate` | `[]` | |
| `earlier` | result | integer | absent: the page reaches the head | 1 or more |
| `seq` | result | integer | required | 0 or more |

- **`limit`**: an integer of at least 1, the most entries a page holds. A
  server MAY answer fewer, and at least one while older entries exist, so a page
  shorter than `limit` does not say the transcript's head is reached: `earlier`
  alone says whether more exist. A
  server MUST refuse a `limit` of 0 with `INVALID_PARAMS`. On
  `_sh.uniji/session/open` it is optional, and an open without it answers the
  whole transcript with no `earlier`.
- **`earlier`**: the marker of where a page begins, which is the `id` of its
  first entry, present only when the transcript holds entries before it. A page
  that reaches the transcript's head carries none.
- **`before`**: the `earlier` of the page the client already holds.
  `_sh.uniji/session/page` answers the newest entries whose `id` is below it, at
  most `limit` of them, in order. A server MUST read it as an `id`, not a position, so a marker whose
  entry a [rewind](./rewind.md) has since cut still reads the entries below
  it. A `before` at or below the first entry's `id` answers an empty
  `transcript` with no `earlier`.
- **`seq`**: as on `_sh.uniji/session/open`. Every record numbered at or below
  it is already in this page's `transcript`, read together with it, and an event
  above it follows the reply. A client MUST drop an event naming an entry of
  this page whose `seq` is at or below it.

`_sh.uniji/session/page` is a read, like `_sh.uniji/session/open`: it never binds, and it
is served for a session in any state. A server MUST refuse an unknown
`sessionId` with `RESOURCE_NOT_FOUND`.

**A server that does not page** declares no `page`. It ignores `limit` on
`_sh.uniji/session/open`, answers the whole transcript with no `earlier`, and
answers `_sh.uniji/session/page` with `METHOD_NOT_FOUND`. A client MUST read an open with
no `earlier` as holding the transcript from its head, whether or not it sent
`limit`.

## Setting a session's title

```json
{"jsonrpc": "2.0", "id": 8, "method": "session/set_title",
 "params": {"sessionId": "sess_123", "title": "  Fix the parser "}}
```

```json
{"jsonrpc": "2.0", "id": 8, "result": {"title": "Fix the parser"}}
```

| `session/set_title` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `title` | params | string | required, unless the server [generates one](#asking-for-a-title) | 1 to 200 characters after trimming |
| `_meta["sh.uniji/sessionSetTitle"]` | params | object | every member absent | [A generated title](#a-generated-title) |
| `title` | result | string | required | |

`session/set_title` is ACP's method
([Session Titles](https://agentclientprotocol.com/protocol/v2/session-titles)):
it sets a session's title to what the caller sends, and answers the title the
server stored. It is served by a server that advertises
`capabilities.session.title`.

- A server MUST trim leading and trailing whitespace from `title` and store
  the trimmed string. It MUST NOT otherwise shorten, rewrite or derive it.
- The result's `title` MUST be the string the server stored.
- A server MUST refuse an empty or whitespace-only title with
  `INVALID_PARAMS`, reason `titleEmpty`. It is not
  [a request for a generated title](#asking-for-a-title), which has no `title`.
- A server MUST refuse a title longer than 200 characters after trimming with
  `INVALID_PARAMS`, reason `titleTooLong`, whose `limit` is 200. Characters are
  Unicode scalar values, not bytes.
- A refused call MUST leave the title unchanged.
- A server MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

`session/set_title` is served in any session state, archived included, and
MUST NOT bind an agent or unarchive a session. A server that keeps
sessions across a restart MUST persist the title before answering, so that a
restart restores it, and MUST then publish an `_sh.uniji/session/changed`
carrying the new title.

> **Divergence.** A server whose agent sets a
> title only on a live agent binds an asleep session to set it, and keeps it
> bound.

### Titles an agent volunteers

An agent MAY send a title through ACP's `session_info_update`. A server adopts
it as the session's title, trimmed, and publishes an `_sh.uniji/session/changed`,
unless:

- the session's title has been set through `session/set_title` at any time,
  including before a restart, or
- the volunteered title is empty after trimming, or longer than 200 characters.

A title set through `session/set_title` MUST outrank every title an agent
volunteers afterwards, for the life of the session. A server MUST drop an
over-long volunteered title, not truncate it.

### A generated title

| `sh.uniji/sessionSetTitle` | Type | Default | Limit |
| --- | --- | --- | --- |
| `generated` | boolean | `false` | |
| `hook` | string | absent: no hook sent it | The token the server gave the hook |
| `propose` | boolean | `false` | Read only on [a request for a title](#asking-for-a-title) |

A `session/set_title` MAY carry `_meta["sh.uniji/sessionSetTitle"].generated: true`:
a title produced for the session without anyone choosing it, such as a
`SessionTitle` hook's answer. A generated title outranks the titles an agent volunteers and
the first prompt line, as a person's does, and a person's outranks it.

- An agent naming its own session acts for the person, so its client sends a
  person's title, without the flag. A server MAY ignore the flag from a client it
  does not trust to send it, and then stores the title as a person's.
- Over a title a person set, a server MUST leave the title unchanged, and MUST answer
  with that title, so the caller reads that its own was not taken.
- A later person's `session/set_title` replaces a generated title, and so does a
  later generated one.
- A request carrying `hook` is a hook's, so its title is a generated one whatever else it
  says.
- A server that does not keep the distinction stores the title as a person's.

### Asking for a title

```json
{"jsonrpc": "2.0", "id": 9, "method": "session/set_title",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 9, "result": {"title": "Fix the parser's error recovery"}}
```

A `session/set_title` with no `title` asks the server to generate one now. It is served by a
server that advertises `capabilities.session._meta["sh.uniji/generateTitle"]`, and any other
refuses it with `INVALID_PARAMS`, as one missing a required member. A `null` `title` is
refused by every server.

A server MUST take the first title a `SessionTitle` hook of the person's answers. With no such
hook, or none with an opinion, it asks the session's own agent, on the session's model where
the agent still takes it and its default where not, handed the end of the transcript, on a session of its own that is never listed. Neither route spends a turn of
the session, adds to its transcript or waits for a turn that is running. The answer is the
stored title, and comes once it is stored, so a client gives the request a deadline over the
time a model takes rather than its usual one.

**Who asked decides what the title replaces.**

- A person's request replaces any title, and its title ranks as one the person set.
- One marked `generated`, or carrying `hook`, is an agent's or a hook's. Its title is
  [a generated one](#a-generated-title). Over a title a person set, the server MUST answer
  with that title, and generates none.

**A person's request beats an agent's or a hook's**, whichever was asked for or is generated
first. While a title is generated the session may take another, and who asked decides which
stays:

- A person's request gives way only to a later title of a person's: one given, or one asked for
  later. A title an agent or a hook gives, asks for or volunteers meanwhile MUST NOT drop it: the
  session shows that title until the person's lands.
- An agent's or a hook's gives way to any later title, and to a person's whenever it was asked
  for.

A server MUST drop a title that gives way, and refuse its request with reason
`titleSuperseded`, whose `title` is the one the session has. Of two requests of a person's, or
two of an agent's or a hook's, the later one's title therefore stays, whichever is generated
first.

**A proposal stores nothing.** On a request carrying
`_meta["sh.uniji/sessionSetTitle"].propose: true`, the server MUST generate a title whoever
set the session's, answer with it, and leave the session's title and any other request for one
as they are. A client shows it to the person, and sends the one they keep as
[a title they gave](#setting-a-sessions-title).

Each refusal is `INVALID_PARAMS`, and leaves the title unchanged:

| Reason | When |
| --- | --- |
| `sessionAsleep` | No hook answered, and no agent is bound to the session |
| `nothingToName` | No hook answered, and the session has no message yet |
| `titleRefused` | A hook refused or failed, named in `hook`; or the agent could not write a title. `detail` says why |
| `titleSuperseded` | The session took a title meanwhile that this one gives way to |

> **Departure.** A `session/set_title` with no `title` is Uniji's own
> ([departures.md](./departures.md#d5)).

### The first prompt line

A session whose title is still the one minted at `session/new` takes the first
non-empty line of its first prompt's text, trimmed. A line over 80 characters
is cut to 80 with an ellipsis as the last. A volunteered title replaces it, and
a title set through `session/set_title` replaces either and is never replaced
by it. A prompt with no text, or one a hook sent, leaves the minted title in place. Beyond this
line, a server MUST NOT derive a title from a session's prompts, transcript or
directory unless [asked to](#asking-for-a-title), by a request or by the configuration of the
person it serves. A title the configuration asks for is
[a generated one](#a-generated-title). Any other automatic titling is a caller's, through
`session/set_title`.

## Closing a session

```json
{"jsonrpc": "2.0", "id": 9, "method": "session/close",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 9, "result": {}}
```

| `session/close` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| (none) | result | `{}` | | |

`session/close` is ACP's close: it stops the session's agent and frees the
resources behind it. The session stays listed, active, with its id, its title,
its mark and its transcript. A close does not file a session away; that is
[`session/archive`](#archiving-a-session). It ends the session's activity on
the connection that sent it, and on no other
([A session active on a connection](#a-session-active-on-a-connection)).

For a bound session, a server MUST, in order:

1. Stop a running turn as `session/cancel` would. The turn ends the ordinary
   way, with an `idle` `state_update` carrying the agent's stop reason
   ([cancellation.md](./cancellation.md)). An agent that cannot be reached
   MUST NOT fail the close.
2. Answer every prompt accepted and not yet inserted with `REQUEST_CANCELLED`
   (`-32800`), recording none of them, as ACP's close does
   ([ACP](https://agentclientprotocol.com/protocol/v2/session-setup#closing-active-sessions)).
   A `session/cancel` keeps them ([cancellation.md](./cancellation.md)).
3. Release its agent. A server in front of an ACP agent that serves
   `session/close` MUST send it ACP `session/close`; one that does not is
   released by dropping the binding. The server MUST keep the agent's own
   session id, so that a later bind can restore it.
4. End the session's background work: the agent stops it on ACP's
   `session/close`, as ACP has it, and the server ends each background tool
   call still open and stops reporting the work.
5. Resolve every permission and elicitation still pending on the session as
   cancelled ([permissions.md](./permissions.md)).
6. Clear `needsUser` ([session-state.md](./session-state.md#background-and-unread)).
7. Publish an `_sh.uniji/session/changed` whose state is `_sh.uniji/asleep`.

A close MUST NOT set `archivedAt`, change `archived`, clear the mark, or release
a worktree the server made for the session. Closing a session releases only
that session: the agent's process, and every other session it serves, MUST
keep running. A close MUST NOT mark the session `_sh.uniji/lost`: that state says the
agent's connection ended, which is a different fact.

Closing a session that is not bound, an archived one included, or that does not
exist MUST be answered with `{}` and change nothing. ACP recommends the same
answer for both
([ACP](https://agentclientprotocol.com/protocol/v2/session-setup#closing-active-sessions)).

> **Divergence.** A server that frees an agent only as it files the session
> away serves no more of a close than step 1: it stops a running turn and
> answers `{}`.

## Archiving a session

```json
{"jsonrpc": "2.0", "id": 13, "method": "session/archive",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 13, "result": {}}
```

| `session/archive` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `_meta["sh.uniji/sessionArchive"]` | params | object | every member absent | [A guarded archive](#a-guarded-archive) |
| (none) | result | `{}` | | |

| `session/unarchive` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| (none) | result | `{}` | | |

`session/archive` is ACP's archive: it frees the session as `session/close`
would, then files it away, keeping its id and transcript.
`session/unarchive {sessionId}` brings it back without binding its agent; the
next prompt binds it, and a client that wants its updates or its commands
[resumes it](#resuming-a-session) once it is back. The archived state is Uniji's addition to ACP's
unstable archive: a person's list of sessions has to say what is done, and that
has to outlive a restart of the server, so a server that keeps sessions across
a restart keeps `archivedAt` with them. Both answer `{}`, and
both are served only by a server that advertises
`capabilities.session.archive`. On such a server every listed session carries
`archived`, a boolean, as ACP's `SessionInfo.archived`.

On `session/archive`, a server MUST do everything
[Closing a session](#closing-a-session) lists for a bound session, and also:

1. set `archivedAt` to now, and, if it keeps sessions across a restart,
   persist it before answering, so that a restart restores the session
   archived;
2. clear the session's mark;
3. release a worktree it made for the session, unless an active session still
   runs there;
4. abandon the session's background work, so that its row carries no
   `background`;
5. publish an `_sh.uniji/session/changed` whose state is `_sh.uniji/asleep`, whose
   `archivedAt` is set and whose `archived` is `true`.

It does so for an unbound session too. The side chats still tied to the session are
[archived and restored with it](#what-follows-the-parent).
On `session/unarchive`, a server MUST clear `archivedAt`, persist the change if it keeps sessions
across a restart, publish an `_sh.uniji/session/changed`, and bind nothing. Archiving an archived session and
unarchiving an unarchived one MUST succeed and change nothing. A server MUST
refuse a session it does not know with `RESOURCE_NOT_FOUND`.

An archive files the session in the server's list, and a server tells the
agent behind it in whatever way that agent serves.

> **Divergence.** A server whose agent lists no
> archived session drops an archived session from the list. A server whose agent is unarchived only by
> loading it starts that agent at the unarchive.

`session/list`'s `archived` reads `archivedAt`: an archived session is listed
under `only` and `include`, and left out of the default `exclude`
([Listing sessions](#listing-sessions)).

### A guarded archive

A server that runs a person's guards before an archive, the `PreArchive`
hook, declares
`capabilities.session._meta["sh.uniji/archiveForce"]`. A guard answers `allow`, `deny` or
`continue` with a `reason`, and a failure of the guard reads as a `deny`.

| `sh.uniji/sessionArchive` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `force` | params | boolean | `false` | only with `sh.uniji/archiveForce` |
| `checking` | result | boolean | `false` | |

`checking: true` says the session is not archived yet: its agent is checking first, or the
archive waits for the running turn to end.

A server MUST run every guard, whatever the others answered, and give one answer for all of them:

- **`deny`** from any guard refuses the archive with `INVALID_PARAMS`, reason `archiveHeld`, `detail`
  the guard's reason and `hook` its command. When several guards object, `detail` lists each
  objection with its hook, in the guards' order and a blank line between, the `reason` of one that
  answered `continue` included, and `hook` is the first that refused. Nothing changed. A client
  shows the whole `detail` and offers to retry with `force`.
- **`continue`**, when none denied, sends the guard's `reason`, or those of several in their order,
  to the session's agent as one turn, framed as the person's archive waiting on a check and
  recorded as the `reason` alone, a [delivery](./transcript.md#deliveries) named `Archive check`, and
  answers `checking: true`: the session is not archived, and the agent archives it once it has
  checked. While the session's
  [`pendingArchive`](./session-state.md#pending-archive) is `checking` or `armed`, a repeated
  request answers the same, and MUST NOT send a second turn or disarm the session. Once the
  agent was asked and the session is still open, a request whose guards answer `continue` again
  MUST be refused with `archiveHeld` and a `detail` saying so, with no `hook`, and MUST NOT send
  another turn, so a client can offer `force`. A prompt from a person or another session, a child's
  finish notice and an archive each end this, and the next `continue` is sent to the agent. A
  server MAY forget it across a restart.
- **`force: true`** skips every guard. It never skips what removing the session's
  worktree protects.
- With a guard declared and a turn running, an allowed archive arms rather than
  cancelling the turn: the session archives when the turn ends normally. With no guard
  declared the archive cancels the turn and lands at once, as it always did. The answer
  to an armed archive carries `checking: true`. A prompt the server's own hooks have not let
  through yet counts as a turn: an archive that would arm waits for their answer, and arms if
  the prompt is accepted. One that lands at once refuses the prompt.

The row says which of the two it is, as its
[`pendingArchive`](./session-state.md#pending-archive), on a server that declares
`sh.uniji/pendingArchive`.

The guards are run once, when the archive is requested, and not again when an armed archive
fires.
They run before `session/archive` is answered, side by side, so a client gives that request a
deadline over the time the slowest can take rather than its usual one.

> **Departure.** `force` and `checking` are Uniji's own
> ([departures.md](./departures.md#d4)).

## Resuming a session

```json
{"jsonrpc": "2.0", "id": 12, "method": "session/resume",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 12, "result": {"configOptions": [{"configId": "model", "...": "..."}]}}
```

| `session/resume` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `replayFrom` | params | `{type: "start"}` | absent: nothing is replayed | `start` is the one cursor |
| `configOptions` | params | array of `InitialSessionConfigOption` | the session's own values | only with `capabilities.session.options` |
| `systemPrompt` | params | `SystemPrompt` | the session's own | as on `session/new` |
| `mcpServers` | params | array of `McpServer` | the session's own | as on `session/new` |
| `additionalDirectories` | params | array of strings | the session's own | as on `session/new` |
| `configOptions` | result | array of `SessionConfigOption` | `[]` | |
| `availableCommands` | result | array of `AvailableCommand` | `[]` | |

`session/resume` is ACP v2's resume: it makes the session
[active on the connection](#a-session-active-on-a-connection), and answers
once the session can take a prompt there.

A resume never unarchives, which is ACP's rule
([Session archive](https://agentclientprotocol.com/rfds/session-archive)). On an archived session
a server MUST refuse it with `INVALID_PARAMS`, reason
[`sessionArchived`](./errors.md#who-an-error-is-for), MUST NOT start an agent, and MUST change
nothing: `archivedAt` stays as it was, and what the resume named is not kept. It judges the session
as it stands when the resume is handled, so one sent before an archive and handled after it is
refused too. A client brings the session back with [`session/unarchive`](#archiving-a-session), then
resumes it. One refused the resume of a session it is opening shows the session as archived, read
with `_sh.uniji/session/open` alone.

A server MUST NOT bind
the agent of an unbound session: the session stays unbound until a prompt
binds it ([Binding at a glance](#binding-at-a-glance)), so resuming the
sessions a client shows wakes none of their agents. The result carries the
session's `configOptions` and `availableCommands`, each omitted when there is
none.

**`mcpServers`** and **`additionalDirectories`** are ACP's: a list named
replaces the session's own, and absent keeps it
([MCP servers and directories](#mcp-servers-and-directories)). An unbound
session keeps what is named for the bind that follows.

**`replayFrom`** is ACP's. Absent, no transcript is replayed, but the server
still sends the session's state as a `state_update` and, when there is a
reading, a `usage_update`, before it answers: ACP has every successful resume
carry the current state, with or without a replay
([Current-state synchronization](https://agentclientprotocol.com/protocol/v2/session-setup#current-state-synchronization)).
On any connection,
`{"type": "start"}` has the server replay the session's whole transcript as
`session/update`s, each entry whole with its `sh.uniji/entry`
([transcript.md](./transcript.md#one-stream-for-every-client)), then
ACP's `replay_complete`, then the session's state as a `state_update` and,
when there is a reading, a `usage_update`, all before it answers. The state is
sent whole, since the live stream only says what moved and a client joining
late saw none of it move. A live update the replay already holds MUST NOT be
sent after it, and none raised once the server has read the request may be
sent before `replay_complete`, however long the resume takes. A notice or a `plan_removed` is never replayed, since
nothing records one.
A server MUST send `replay_complete` exactly once for each such resume, even
when the transcript is empty, and MUST NOT send it for a resume with no
`replayFrom` or one it fails to replay
([Replay Complete](https://agentclientprotocol.com/protocol/v2/session-setup#replay-complete)).
A session deleted after the resume succeeds but before its replay is read
fails the resume with `RESOURCE_NOT_FOUND`.
A server MUST refuse any other cursor with `INVALID_PARAMS` before the resume
does anything, as ACP has a receiver that does not know a cursor do
([Resuming Sessions](https://agentclientprotocol.com/protocol/v2/session-setup#resuming-sessions)).
A Uniji client may read history from
[`_sh.uniji/session/open`](#opening-a-session) instead, and send no `replayFrom`.

**`systemPrompt`** is ACP's, and replaces the session's own
([A system prompt](#a-system-prompt)); an unbound session keeps it for the bind
that follows.

**`configOptions`** is ACP's, unstable: values the session takes before any
replay and before the answer, so the result carries them. Naming any binds an
unbound session, as `session/set_config_option` does.
Only a server advertising `capabilities.session.options` takes it; see
[session-config-options.md](./session-config-options.md#starting-values).

> **Divergence.** A server that loads an agent to answer a resume
> starts that agent at the resume, and refuses one whose agent fails it with
> `AGENT_UNAVAILABLE`: reason `cannotRun`, `hooksNotLoaded`, `unreachable` or `agentFailed`.

- Resuming a session already active on the connection synchronizes it again,
  as ACP has it, and changes nothing else.
- If the bind that `configOptions` asks for fails, the values are not taken,
  as a value the agent does not take is ignored
  ([starting values](./session-config-options.md#starting-values)). The resume
  still answers, with the set the session holds, and the next prompt retries
  the bind.
- A server MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

**A prompt a person sends to an archived session, or a `session/set_config_option`, brings it
back first**, then runs: another connection may have archived a session active
on this one. The session is the server's, and binding it is the
server's job, as it already is after a restart. An archive that lands between
bringing it back and the bind wins: the bind is refused with `AGENT_UNAVAILABLE`,
and the session stays archived with no agent. A client whose connection the session is not active
on resumes it before either: for a person's prompt it answers the refused resume with
`session/unarchive`, a second resume, then the prompt. `session/resume`,
`_sh.uniji/session/open` and `session/set_title` never bring a session back.

## Deleting a session

```json
{"jsonrpc": "2.0", "id": 14, "method": "session/delete",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 14, "result": {}}
```

| `session/delete` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| (none) | result | `{}` | | |

`session/delete` is ACP's delete: the session no longer appears in any
`session/list`. The Uniji protocol's delete is a hard delete, and cannot be
undone. It is served only by a server that advertises
`capabilities.session.delete`.

A server MUST close the session first, as `session/close` does, then remove
its row and its transcript, and publish `_sh.uniji/session/deleted {sessionId}`
on the `sessions` topic. A server in front of an ACP agent that serves delete
MUST also send it ACP `session/delete`, so the agent's own copy goes too,
starting the agent to receive it if it is not running. A delete whose agent
cannot be started still removes the session.

> **Divergence.** A server whose agent refuses
> to delete a session another of its clients holds open refuses the delete
> with `AGENT_UNAVAILABLE`, rather than closing the session first.

The side chats still tied to the session are
[deleted with it](#what-follows-the-parent).

An active session is closed first, as ACP has it. Deleting a session that is already deleted, or that
never existed, MUST be answered with `{}`, where ACP says SHOULD
([ACP](https://agentclientprotocol.com/protocol/v2/session-delete#semantics)).

## Marking a session read

```json
{"jsonrpc": "2.0", "id": 10, "method": "_sh.uniji/session/mark_read",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 10, "result": {}}
```

| `_sh.uniji/session/mark_read` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| (none) | result | `{}` | | |

`_sh.uniji/session/mark_read` says a person has seen the session's latest turn
end. It clears `unreadSince` ([session-state.md](./session-state.md#background-and-unread))
for every client, since read state is held by the server rather than by any
one client.

A server that holds a session's `unreadSince` MUST clear it and publish an
`_sh.uniji/session/changed` without it. Marking a session that has nothing unread
MUST be answered with `{}` and change nothing, so a client may send it
whenever it shows a transcript. A server that tracks no read state answers
`{}`. A server MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

A client SHOULD send it when a transcript becomes visible with `unreadSince`
set, and when `unreadSince` appears on a transcript already visible while the
app is in front. It SHOULD NOT send it from a list row or a preview: neither
shows the turn end.

## Pinning or setting aside a session

```json
{"jsonrpc": "2.0", "id": 11, "method": "_sh.uniji/session/set_mark",
 "params": {"sessionId": "sess_123", "mark": "pinned"}}
```

```json
{"jsonrpc": "2.0", "id": 11, "result": {}}
```

| `_sh.uniji/session/set_mark` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `mark` | params | `"pinned"`, `"set_aside"`, `"default"` | required | a mark `sh.uniji/mark` lists, or `default` |
| (none) | result | `{}` | | |

`_sh.uniji/session/set_mark` sets where a person keeps a session in the list:
`pinned`, `set_aside`, or `default` to clear either. It sets the row's
`mark` ([session-state.md](./session-state.md#mark)) for every client,
since the mark is held by the server rather than by any one client.

A server serves it when `capabilities.session._meta["sh.uniji/mark"]` lists a
mark ([initialization.md](./initialization.md#capabilities)). One that lists
none MUST refuse it with `METHOD_NOT_FOUND`. One that lists only one MUST
refuse the other's mark with `INVALID_PARAMS`, and `default` is served
whenever it lists any. A client MUST NOT offer to pin or to set aside on a server
that does not list it.

A server that serves it:

- MUST keep the mark across a restart, when it keeps sessions across one.
- MUST publish an `_sh.uniji/session/changed` carrying the new mark, and MUST NOT
  publish one when the session already has that mark.
- MUST clear the mark when the session is archived, so an unarchived session
  comes back with `default`. An archived session carries no mark:
  `_sh.uniji/session/set_mark` on one MUST be refused with `INVALID_PARAMS`,
  reason `sessionArchived`.
- MUST refuse a `mark` it does not know with `INVALID_PARAMS`, rather than
  read it as `default`.
- MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

## Moving a session

```json
{"jsonrpc": "2.0", "id": 12, "method": "_sh.uniji/session/set_parent",
 "params": {"sessionId": "sess_123", "parent": "sess_456"}}
```

```json
{"jsonrpc": "2.0", "id": 12, "result": {}}
```

| `_sh.uniji/session/set_parent` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `parent` | params | string or null | required | a session the server lists, or `null` for the top level |
| (none) | result | `{}` | | |

`_sh.uniji/session/set_parent` puts a session under another one in the list, or at the top
level. It sets the row's `parent` ([session-state.md](./session-state.md#parent)) for every
client. The sessions under the one moved keep their own `parent`, so they move with it. Its
`origin` does not change.

A server serves it when `capabilities.session._meta` carries `sh.uniji/parent`
([initialization.md](./initialization.md#capabilities)), and MUST otherwise refuse it with
`METHOD_NOT_FOUND`.

A server that serves it:

- MUST keep the `parent` across a restart, when it keeps sessions across one.
- MUST publish an `_sh.uniji/session/changed` carrying the new `parent`, and MUST NOT
  publish one when the session already has it.
- MUST refuse with `INVALID_PARAMS`, changing nothing:
  - a `parent` that is the session itself, or any session under it, at any depth and
    through an archived one;
  - a `parent` that is a [sub-agent](./session-state.md#sub-agent), and a `sessionId`
    that is one;
  - a `sessionId` that is a side chat still [tied to its parent](#detaching-a-side-chat);
  - a `parent` it does not list;
  - an archived session as either, with the reason `sessionArchived`;
  - params with no `parent`, which are not read as `null`.
- MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

A server that relays others lists their sessions, so a session of its own MAY sit under
one of theirs. The request goes to the server that holds `sessionId`, which refuses a
`parent` it does not list itself.

## Detaching a side chat

```json
{"jsonrpc": "2.0", "id": 12, "method": "_sh.uniji/session/detach",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 12, "result": {"sessionId": "sess_123"}}
```

| `_sh.uniji/session/detach` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | a side chat whose row carries `sideChat.detachable: true` |
| `sessionId` | result | string | required | |

A [side chat](./fork.md#side-chats) is tied to its parent from its start, and its row says so
as [`sideChat`](./session-state.md#side-chat). `_sh.uniji/session/detach` ends the tie, for
good: the session is then one like any other, which a person moves, and which its former
parent's archive no longer reaches.

The row grants it: no member of `initialize` does. A client sends it only for a row whose
`sideChat.detachable` is `true`.

A server that serves it:

- MUST clear the row's `sideChat`, and leave its `origin` and its `parent` as they are.
- MUST keep the session detached across a restart, when it keeps sessions across one.
- MUST publish an `_sh.uniji/session/changed` without the `sideChat`.
- MUST answer the session's id. It is another than the one asked where the side chat becomes a
  session of its own by taking a new id, and a client goes on with the id answered.
- MUST refuse with `INVALID_PARAMS`, changing nothing:
  - a session that is not a tied side chat, a detached one included, and one whose
    `detachable` is `false`, with the reason `notDetachable`;
  - an archived one, with the reason `sessionArchived`.
- MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

### What follows the parent

A server that marks a side chat `sideChat` MUST, for each one tied to the session a request
names:

- **on `session/archive`**, archive it as a `session/archive` of its own would, once the parent
  is archived. A running turn is cancelled, or holds the archive where a guard is declared.
  Its own [guards](#a-guarded-archive) are asked, unless the parent's archive carried `force`,
  and one they refuse or check first stays open, with its parent archived. A side chat whose own
  agent archives the parent is archived when its turn ends. One detached before its archive
  lands stays open, and an archive pending on it for its parent alone ends with the tie.
- **when the parent is brought back**, by `session/unarchive` or a prompt, bring back
  each side chat archived with the parent or since. One archived before its parent stays
  archived. An archive still pending on a side chat stands, and
  [`_sh.uniji/session/disarm_archive`](#keeping-an-armed-session) ends it.
- **on `session/delete`**, delete it, archived or not, before the parent. When one cannot be
  deleted, the delete is refused and the parent stays.

A side chat is still archived, restored and deleted alone by a request that names it. A fork, a
session the parent's agent started and a detached side chat follow nothing. A `session/close`
of the parent closes the parent alone.

## Dismissing a request

```json
{"jsonrpc": "2.0", "id": 12, "method": "_sh.uniji/session/dismiss_attention",
 "params": {"sessionId": "sess_123", "reason": "Pull request 1412 is ready to merge"}}
```

```json
{"jsonrpc": "2.0", "id": 12, "result": {}}
```

| `_sh.uniji/session/dismiss_attention` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| `reason` | params | string | required | the row's `needsUser` |
| (none) | result | `{}` | | |

`_sh.uniji/session/dismiss_attention` puts aside what an agent asked of a person: the
row's `needsUser` and the `attention` beside it
([session-state.md](./session-state.md#background-and-unread)), for every client. It
stops nothing: background work keeps running, and a review stays open.

A server serves it when `capabilities.session._meta` carries `sh.uniji/attention`
([initialization.md](./initialization.md#capabilities)), and MUST otherwise refuse it with
`METHOD_NOT_FOUND`. A client MUST NOT offer it on a server that does not declare it, nor
for a row whose `attention` is absent.

A server that serves it:

- MUST answer `{}` and change nothing when `reason` is not that of the session's open
  request, or it has none. A dismissal sent as the agent raises a new request then
  leaves the new one.
- MUST otherwise clear `needsUser` and `attention`, and publish an
  `_sh.uniji/session/changed`. A request held in the background then shows the server's own
  sentence again.
- MUST show nothing and push nothing when the same `reason` is raised again, whatever its
  details, until a person next prompts or steers the session. A message from another
  session does not end the dismissal. A different `reason` shows, and ends it.
- MUST keep the dismissal across a restart, when it keeps sessions across one. One that
  cannot save it MUST refuse the call and leave the request open.
- MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

## Keeping an armed session

```json
{"jsonrpc": "2.0", "id": 13, "method": "_sh.uniji/session/disarm_archive",
 "params": {"sessionId": "sess_123"}}
```

```json
{"jsonrpc": "2.0", "id": 13, "result": {}}
```

| `_sh.uniji/session/disarm_archive` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `sessionId` | params | string | required | |
| (none) | result | `{}` | | |

`_sh.uniji/session/disarm_archive` keeps a session whose row reads `pendingArchive: "armed"`
([session-state.md](./session-state.md#pending-archive)). Its turn runs on, and the session
stays in the list when it ends.

A server serves it when `capabilities.session._meta` carries `sh.uniji/pendingArchive`
([initialization.md](./initialization.md#capabilities)), and MUST otherwise refuse it with
`METHOD_NOT_FOUND`. A client MUST NOT offer it on a server that does not declare it.

A server that serves it:

- MUST disarm an armed session, whoever armed it, leave its turn and its queued prompts as
  they are, and publish an `_sh.uniji/session/changed` whose row carries no `pendingArchive`.
- MUST answer `{}` and change nothing for a session that is not armed, one that is
  `checking` included: `session/cancel` stops a check, as any turn. A disarm sent as the
  turn ends may find the session archived already, and `session/unarchive` brings it back.
- MUST keep the disarm across a restart, when it keeps sessions across one. One that cannot
  save it MUST refuse the call and leave the session armed.
- MUST refuse an unknown `sessionId` with `RESOURCE_NOT_FOUND`.

The disarm is the person's. An agent that asks again to be archived arms the session again.

A client offering to archive an armed session at once sends `session/archive` with `force`
([A guarded archive](#a-guarded-archive)): the guard passed when the session armed, and is not
asked twice. It MAY offer the same for a session that is `checking`, which stops the check.
