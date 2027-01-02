# Initialization

Every connection begins with ACP v2's
[`initialize`](https://agentclientprotocol.com/protocol/v2/initialization),
with ACP's params, ACP's version negotiation and ACP's result. The server
plays ACP's agent role. What the Uniji protocol adds sits in `_meta`, as ACP's
extension form has it, so both frames are exactly ACP's `InitializeRequest`
and `InitializeResponse`. The Uniji protocol's own
[version](#the-uniji-protocols-version) is under `_meta["sh.uniji/initialize"]`, and Uniji's [capabilities](#capabilities) under
`capabilities._meta`. A peer that sends none of them is served as an ACP
client. Until `initialize` succeeds the connection is not promoted, and the
server serves nothing else on it, refusing every other request with reason
`initializeRequired` ([transports.md](./transports.md#connection-lifecycle)).

```mermaid
sequenceDiagram
    participant C as Caller
    participant S as Server

    Note over C,S: Connection opened, unpromoted
    C->>S: initialize
    Note right of S: Negotiate the versions
    S-->>C: initialize result
    Note over C,S: Promoted: methods served, notifications streamed
```

## `initialize`

A peer MUST send `initialize` as its first request on every connection,
including every reconnection, and MUST NOT send another request until it has
the result, as
[ACP](https://agentclientprotocol.com/protocol/v2/initialization#before-initialization-completes)
has it.

```json
{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {
  "protocolVersion": 2,
  "info": {"name": "example-client", "version": "0.4.0"},
  "_meta": {"sh.uniji/initialize": {"version": "0.1.0"}}
}}
```

The server MUST answer with ACP's `InitializeResponse`:

```json
{"jsonrpc": "2.0", "id": 1, "result": {
  "protocolVersion": 2,
  "info": {"name": "example-server", "version": "0.4.0"},
  "capabilities": {
    "session": {"prompt": {"image": {}}, "delete": {},
                "_meta": {"sh.uniji/mark": {"marks": ["pinned"]}}},
    "_meta": {
      "sh.uniji/backends": [{"id": "example-server", "name": "Example", "kind": "example",
                             "link": "live"}],
      "sh.uniji/agents": [{"name": "agent-a", "command": "agent-a-acp", "backend": "example-server"},
                         {"name": "agent-b", "command": "agent-b-acp", "backend": "example-server"}],
      "sh.uniji/home": "/home/someone",
      "sh.uniji/defaultCwd": "/home/someone/work",
      "sh.uniji/subscriptions": {"topics": ["sessions"]}
    }
  },
  "_meta": {"sh.uniji/initialize": {"version": "0.1.0"}}
}}
```

| `initialize` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `protocolVersion` | params | integer | required | 0 to 65535 | ACP's: the latest ACP protocol version the caller speaks. See [Protocol version](#protocol-version) |
| `info` | params | `Implementation` | required | | ACP's: the caller's name and version |
| `capabilities` | params | `ClientCapabilities` | `{}` | | ACP's client capabilities, with Uniji's in their `_meta`. See [Capabilities](#capabilities) |
| `_meta["sh.uniji/initialize"]` | params | object | absent: the caller speaks no Uniji protocol version | | [Below](#shunijiinitialize) |
| `protocolVersion` | result | integer | required | 0 to 65535 | ACP's: the agreed ACP version |
| `info` | result | `Implementation` | required | | ACP's: the server's name and version. `version` is the semver release of the server's product, not the protocol's. A caller that cannot read it as semver treats the release as unknown, never as incompatible |
| `capabilities` | result | `AgentCapabilities` | `{}` | | ACP's agent capabilities, with Uniji's in their `_meta` |
| `authMethods` | result | array of `AuthMethod` | absent | | ACP's. Never sent: it would name one agent's, and a server runs several. `_sh.uniji/auth/status` lists each agent's ([accounts.md](./accounts.md#an-agents-sign-in)) |
| `_meta["sh.uniji/initialize"]` | result | object | required | | [Below](#shunijiinitialize) |

### `sh.uniji/initialize`

| `sh.uniji/initialize` | In | Type | Default | Limit | |
| --- | --- | --- | --- | --- | --- |
| `version` | params | string | absent: the caller speaks none | `major.minor.patch`, each part 0 to 65535 | The version of the Uniji protocol the caller speaks. See [The Uniji protocol's version](#the-uniji-protocols-version) |
| `version` | result | string | required | `major.minor.patch`, each part 0 to 65535 | The agreed Uniji protocol version, or the server's own when the caller sent none |

A caller MUST read a reply whose `sh.uniji/initialize` is absent or does not
decode as a server that speaks no Uniji protocol version it knows.

The server refuses an `initialize`:

| When | Code |
| --- | --- |
| `protocolVersion` is missing, not an integer, or outside 0 to 65535 | `INVALID_PARAMS` (`-32602`) |
| `protocolVersion` is below 2 | `UNSUPPORTED_ACP_VERSION` (`-32022`) |
| `protocolVersion` is 2, and the params do not decode: a missing ACP member | `INVALID_PARAMS` (`-32602`) |
| The caller's `version` cannot be agreed with the server's | `UNSUPPORTED_PROTOCOL_VERSION` (`-31001`) |
| It follows [another request](#repeating-initialize) on a promoted connection | `INVALID_REQUEST` (`-32600`), reason `alreadyInitialized` |

A `sh.uniji/initialize` that does not decode is read as absent, as ACP reads an
undecodable `_meta` member. That includes one whose `version` is not `major.minor.patch`. A member
the protocol does not define is ignored, and a server MAY read one of its own there. The server reads
`protocolVersion` before any other param, so the first two rows answer
whatever else the request holds. A refused `initialize` leaves the
connection open, as it was before, and the caller MAY send another.

## Repeating `initialize`

As in
[ACP](https://agentclientprotocol.com/protocol/v2/initialization#repeating-initialization),
the caller MAY repeat `initialize` any number of times before its first other
request, awaiting each result before sending the next. The server handles each
like the first, and the latest successful one is in effect: a repeat that fails
leaves the previous one standing. Every other request sent on a promoted
connection ends this, one the server refuses or does not know included; a
notification does not.

The connection's stream starts at the first successful `initialize`, without
waiting for another request. A repeat restarts it from the new parameters: what
follows the repeat's result is delivered as they have it
([subscriptions.md](./subscriptions.md)), and a notification sent before that
result stays as the previous parameters had it. Nothing is replayed.

## Protocol version

`protocolVersion` is ACP's, negotiated
[ACP's way](https://agentclientprotocol.com/protocol/v2/initialization#version-negotiation):
the caller sends the latest ACP version it speaks, and the server answers with
the highest it speaks that is not above it. This specification is written
against **ACP protocol version 2**, the only version a server speaks:

- `2` is answered `2`.
- A version above 2 is answered `2`. The server MUST ignore the params it
  cannot read as version 2 rather than refuse the request, `info` included. A
  caller that does not speak version 2 SHOULD close the connection and tell its
  user.
- A version below 2 MUST be refused with `UNSUPPORTED_ACP_VERSION` (`-32022`),
  whose `data` holds the version `requested` and the versions `supported`:

```json
{"jsonrpc": "2.0", "id": 1, "error": {
  "code": -32022,
  "message": "no ACP version at or below 1 is served",
  "data": {"requested": 1, "supported": [2]}
}}
```

## The Uniji protocol's version

`version` is a string, `major.minor.patch`, each part a decimal integer from 0
to 65535 with no sign, prefix or suffix: the version of the Uniji protocol, what
Uniji adds to ACP. Anything else does not decode. This specification describes
version **0.1.0**, a draft: what each part promises is in
[extensibility.md](./extensibility.md#capabilities-and-unijis-version).

When a caller sends `version`, the server agrees on a version both speak and
refuses any other `-31001`, never silently accepting it. The patch never decides.

- **Under 0.x**, the two versions MUST have the same major and minor. The agreed
  version is the lower of the two.
- **From 1.0.0**, the two versions MUST have the same major. The agreed version
  is the lower of the two, so its minor is the lower common minor.

| Caller | Server | Agreed |
| --- | --- | --- |
| `0.1.2` | `0.1.0` | `0.1.0` |
| `0.2.0` | `0.1.0` | refused `-31001` |
| `1.2.0` | `1.4.1` | `1.2.0` |
| `2.0.0` | `1.4.1` | refused `-31001` |

A caller MUST read the agreed version by the same rule, and close the connection
on one it cannot agree with.

Both peers MUST act according to the agreed version, and a caller MUST NOT use
a method, member or value introduced after it. While the version is 0.1, a
patch may break, so the agreed version does not promise a name the other peer
has since removed: that peer refuses it as it refuses any name it does not
serve, and a caller reads a feature from capabilities, not from the version. A caller that sends no
`version` agrees to none: the server answers its own, and the caller uses only
what its capabilities gate.

A feature added within a version is announced through a capability rather than
a version bump; see [extensibility.md](./extensibility.md).

## Capabilities

Capabilities are ACP's
[open objects](https://agentclientprotocol.com/protocol/v2/initialization#capabilities)
in both directions: `initialize`'s params carry the caller's, and its result
the server's. Uniji's sit in the `_meta` of the object they extend: the
capabilities object's own `_meta`, or `capabilities.session._meta` for what
extends ACP's session capabilities. Each is one key, `sh.uniji/<name>`. ACP's
rules hold, and Uniji adds the last two
([extensibility.md](./extensibility.md)):

- A peer MUST treat a capability that is absent as not served, and a new one
  is never a breaking change.
- A peer MUST ignore a capability it does not recognise, and MUST NOT fail
  `initialize` over one.
- A peer MUST read a capability whose value it cannot decode as absent.
- A peer MUST NOT advertise a feature it does not serve.

A key of Uniji's found anywhere else, such as at the root of `capabilities`,
is not a capability and MUST NOT be read as one.

### The caller's capabilities

| Key | Shape | |
| --- | --- | --- |
| ACP's | `ClientCapabilities` | `elicitation.form` decides whether a connection is sent `elicitation/create` ([elicitation.md](./elicitation.md#asking-every-connection)); `session.promptSuggestions` whether it hears prompt suggestions; `session.rewind` whether it hears `session_rewound` and which cursors a rewind takes ([rewind.md](./rewind.md#cursors)). No server reads the rest |

Uniji defines no caller capability of its own: every connection receives the
same `session/update`s, and a caller that knows Uniji's members reads them from
`_meta` ([transcript.md](./transcript.md#one-stream-for-every-client)).

### The server's capabilities

In `capabilities.session`, ACP's
[session capabilities](https://agentclientprotocol.com/protocol/v2/initialization#session-capabilities),
always present:

| Key | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `prompt` | ACP's `PromptCapabilities` | required | | What content every agent accepts in `session/prompt`; a session's own is on its row |
| `delete` | `{}` | absent: not served | | ACP's. `session/delete` is served ([session-setup.md](./session-setup.md#deleting-a-session)) |
| `archive` | `{}` | absent: not served | | ACP's, unstable. `session/archive` and `session/unarchive` are served, `session/list` takes `archived`, and each listed session carries `archived` ([session-setup.md](./session-setup.md#archiving-a-session)) |
| `title` | `{}` | absent: not served | | ACP's. `session/set_title` is served ([session-setup.md](./session-setup.md#setting-a-sessions-title)) |
| `options` | `{}` | absent: not served | | ACP's. `session/options` is served and `session/new` takes `configOptions` ([session-config-options.md](./session-config-options.md#before-a-session-exists)) |
| `fork` | `{}` | absent: not served | | ACP's, unstable. The server implements `session/fork`. Which sessions fork is each one's `capabilities.fork` ([fork.md](./fork.md#which-sessions-can-fork)) |
| `mcp` | `{stdio?, http?}` | absent: no transport | | ACP's. `session/new`, `session/resume` and `session/fork` take `mcpServers` of each transport named ([session-setup.md](./session-setup.md#mcp-servers-and-directories)) |
| `additionalDirectories` | `{}` | absent: not taken | | ACP's. The same for `additionalDirectories`, which `session/options` takes too |
| `systemPrompt` | `{mode?: {override?}}` | absent: not taken | | ACP's. The server passes a `systemPrompt` to each session's agent that takes it, in the modes listed, and refuses the rest ([session-setup.md](./session-setup.md#a-system-prompt)) |
| `sh.uniji/sessionOptions` | `{}`, under `_meta` | absent: not taken | | `session/options` takes an agent and starting values ([session-config-options.md](./session-config-options.md#before-a-session-exists)) |
| `sh.uniji/worktree` | `{}`, under `_meta` | absent: not taken | | `session/new` takes a worktree ([session-setup.md](./session-setup.md#creating-a-session)) |
| `sh.uniji/mark` | `{marks}`, under `_meta` | absent: not served | | The marks `_sh.uniji/session/set_mark` takes, each held as a session's [`mark`](./session-state.md#mark) |
| `sh.uniji/parent` | `{}`, under `_meta` | absent: not served | | `_sh.uniji/session/set_parent` [moves a session](./session-setup.md#moving-a-session) under another one |
| `sh.uniji/attention` | `{}`, under `_meta` | absent: not served | | `_sh.uniji/session/dismiss_attention` [puts a request aside](./session-setup.md#dismissing-a-request) |
| `sh.uniji/startKey` | `{}`, under `_meta` | absent: a `startKey` is ignored | | `session/new` [reclaims a start](./session-setup.md#reclaiming-a-start) |
| `sh.uniji/page` | `{}`, under `_meta` | absent: not served | | The server [pages a transcript](./session-setup.md#paging-a-transcript) |
| `sh.uniji/archiveForce` | `{}`, under `_meta` | absent: `force` is ignored | | `session/archive` takes `force`, and the server [runs the archive guards](./session-setup.md#a-guarded-archive) |
| `sh.uniji/pendingArchive` | `{}`, under `_meta` | absent: not served | | A row says its [`pendingArchive`](./session-state.md#pending-archive), and `_sh.uniji/session/disarm_archive` [keeps an armed session](./session-setup.md#keeping-an-armed-session) |
| `sh.uniji/diff` | `{}`, under `_meta` | absent: not served | | `_sh.uniji/session/diff` answers [what a session's worktree changed](./session-diff.md) |
| `sh.uniji/references` | `{}`, under `_meta` | absent: not served | | `_sh.uniji/session/references` answers [what a session's transcript names or holds](./session-references.md) |
| `sh.uniji/generateTitle` | `{}`, under `_meta` | absent: a `title` is required | | `session/set_title` with no `title` [generates one](./session-setup.md#asking-for-a-title) |

`session/list`, `session/resume` and `session/close` are baseline in v2, and
every server serves them. `mcp` and `additionalDirectories` are advertised by a
server that passes a client's MCP servers or roots on to its agents, and by no
other.

#### `sh.uniji/mark`

| `sh.uniji/mark` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `marks` | array of strings | required | `pinned`, `set_aside` | Each mark `_sh.uniji/session/set_mark` takes; a server serves only the ones it lists |

A client MUST NOT offer a mark that is not listed, and MUST ignore one it does
not know, offering the rest.

In `capabilities._meta`:

| Key | Type | Default | Limit | Present |
| --- | --- | --- | --- | --- |
| `sh.uniji/agents` | array of `{name, command, available?, remedy?, label?, icons?, backend?}` | required | | Always |
| `sh.uniji/backends` | array of `{id, name, kind, link, since?, reason?, via?, capabilities?}` | required | | Always ([servers.md](./servers.md)) |
| `sh.uniji/agentList` | `{}` | absent: not served | | When the server serves `_sh.uniji/agent/list` |
| `sh.uniji/subscriptions` | `{topics}` | absent: not served | | When the server serves `_sh.uniji/subscribe` |
| `sh.uniji/home` | string | absent: paths are shown whole | absolute, canonical path | When the server can resolve its home directory |
| `sh.uniji/defaultCwd` | string | absent: only absolute or `~` paths are taken | absolute, canonical path | When the server knows where a `session/new` with no `cwd` runs |
| `sh.uniji/upstream` | `{name, version?, hostname?}` | absent | | When the server reaches its agents through another server, and that one says what it is |
| `sh.uniji/upload` | `{maxSize}` | absent: not served | | When the server serves `_sh.uniji/file/upload` ([files.md](./files.md)) |
| `sh.uniji/fetch` | `{maxSize, paths?}` | absent: not served | | When the server serves `_sh.uniji/file/fetch` ([files.md](./files.md)) |
| `sh.uniji/accounts` | `{role?}` | absent: not served | | When the server reports account usage ([accounts.md](./accounts.md)) |
| `sh.uniji/auth` | `{}` | absent: not served | | When the server signs its agents in and out ([accounts.md](./accounts.md#an-agents-sign-in)) |
| `sh.uniji/directories` | `{}` | absent: not served | | When the server serves `_sh.uniji/directory/list` |
| `sh.uniji/push` | `{version?, maxBindings?, maxPushUrl?, maxSendToken?}` | absent: not served | | When the server serves `_sh.uniji/push/register` and `_sh.uniji/client/presence` ([push.md](./push.md#capability)) |

**`sh.uniji/agents`**: every agent this server was started with, as its name
and the command line that starts it. The server MUST list them in declaration
order, and **the first available one is the default**: the agent a
`session/new` naming none is routed to. `command` is carried so a person can
tell apart two servers that both call their agent `default`. A client shows it
or ignores it, and MUST NOT run it: it is a command line on the server's host,
which the server alone starts.

An agent the server knows but cannot run is still listed, with `available:
false` and, when the server can say what would fix it, a `remedy` written for
a person. An absent `available` reads `true`, and a server SHOULD omit it for
an agent that can run. A client MUST NOT preselect an unavailable agent,
and SHOULD show its remedy where it is offered. A `session/new` naming one
fails with `AGENT_UNAVAILABLE`.

An agent MAY carry a `label`: the name a person is shown for it, such as
`Agent A` for `agent-a`. It is display only. The `name` stays the agent's
identity (what `session/new` names, what a session row's `agent` carries,
what a client stores), and a client MUST NOT select or route by the label. A
client shows the `name` where the label is absent, and a server SHOULD omit
it when it has none.

An agent MAY carry `icons`: ACP's [`Icon`](https://agentclientprotocol.com/protocol/v2/schema#icon)s,
the pictures a person knows the agent by. Each `src` is a `uniji://media/` uri,
where ACP's `Icon` admits only `https:` and `data:`: the picture is the
server's, and reaches a client on the connection it already holds. A client
fetches the first icon's `src` with
[`_sh.uniji/file/fetch`](./files.md#fetching-a-file) on the same connection, naming the agent in `agent`, and draws it
where it would draw the agent's mark, keeping the mark until it loads and when
the fetch fails. Like the label it is display only, and a server omits `icons`
when the agent has none.

An agent names the server that runs it in `backend`, the `id` of one listed under
`sh.uniji/backends`. A server MUST send it on every agent. What an absent one
reads as: [servers.md](./servers.md#capability).

**`sh.uniji/backends`**: the servers whose sessions this one serves, itself first,
whether it reaches each, and what it serves of each. The capabilities on this page
are the server's own; another listed server's are on its entry. Specified in
[servers.md](./servers.md#capabilities).

### `sh.uniji/agentList`

The server serves `_sh.uniji/agent/list`, which takes no params and answers
`{agents}`: the list `sh.uniji/agents` holds, read again now, under the same
rules.

| `_sh.uniji/agent/list` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `agents` | result | array of `{name, command, available?, remedy?, label?, icons?, backend?}` | required | |
 A server whose set can change while a connection stays open answers
with the current set. A client SHOULD re-read it before offering a choice of
agent on a connection opened earlier, and keeps the `initialize` list when
the capability is absent.

### When the agents change

```json
{"jsonrpc": "2.0", "method": "_sh.uniji/agents/changed", "params": {
  "agents": [{"name": "agent-a", "command": "agent-a-acp", "backend": "example-server"},
             {"name": "agent-c", "command": "agent-c-acp", "backend": "example-server"}]
}}
```

| `_sh.uniji/agents/changed` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `agents` | params | array of `{name, command, available?, remedy?, label?, icons?, backend?}` | required | |

The whole list `sh.uniji/agents` holds, under the same rules, sent when an agent is added,
removed, or declared with another command or label while connections stay open.

- A server whose set can change while a connection stays open SHOULD send it to every
  connection that declared `sh.uniji/initialize`, whatever it subscribed to. It belongs to
  no topic and carries no `seq` ([subscriptions.md](./subscriptions.md#sequence-numbers)):
  the `initialize` result is its snapshot, and the connection's stream starts there.
- A server that lists the agents of others beside its own never passes on one server's push,
  which a client would take for the whole list: its clients re-read
  `_sh.uniji/agent/list`.
- A client replaces the list it holds with `agents`, its first available agent becoming the
  default. A `session/new` naming an agent the list no longer holds is refused as one naming
  an agent the server never ran.
- A client that does not read it keeps the `initialize` list and re-reads
  `_sh.uniji/agent/list` as above.

**`sh.uniji/home`**: the server host's home directory, as an absolute, canonical
path, so a client can abbreviate the paths it draws with `~`. A client on
another machine cannot work this out itself. When it is absent a client shows
paths whole.

**`sh.uniji/defaultCwd`**: the absolute, canonical path a `session/new` with no
`cwd` runs in. A client resolves a typed bare name against it, so `work` means
the directory beside where a session would have run anyway. When it is absent
a client accepts only an absolute path or one under `~`.

**`sh.uniji/upstream`** says which server this one reaches its agents through, its
**upstream**, since its `info` names itself:

| `sh.uniji/upstream` | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `name` | string | required | | The protocol the upstream speaks, such as `relay` |
| `version` | string | absent | | The upstream server's own version |
| `hostname` | string | absent | | The name of the machine the upstream runs on |

A server sends only what its upstream reported, and omits `sh.uniji/upstream`
when that is neither member. A client offers `hostname` as the server's name
when one is first added; without it, it derives a name from the address.

**`sh.uniji/subscriptions`** lists the topics `_sh.uniji/subscribe` accepts;
its member table, and what a server that does not advertise it delivers, are in
[subscriptions.md](./subscriptions.md#the-shunijisubscriptions-capability).

**`sh.uniji/upload`** and **`sh.uniji/fetch`**: that the server serves
[`_sh.uniji/file/upload`](./files.md#uploading-a-file) and
[`_sh.uniji/file/fetch`](./files.md#fetching-a-file), each with the largest file, in bytes
before base64, it stores or returns whole (`maxSize`), bounded by the
[message size](./transports.md#message-size). `sh.uniji/fetch` has `paths`, `{}`,
when a fetch also reads a file in a browsable root by its path. Their members,
and what a client offers without each: [files.md](./files.md).

**`sh.uniji/accounts`**: that the server reports the logins its sessions run
under, and their usage: it serves `_sh.uniji/account/list` and the `accounts` topic.
Specified in [accounts.md](./accounts.md).

**`sh.uniji/auth`**: that the server says whether each agent is signed in, and signs
it in and out: it serves `_sh.uniji/auth/status`, `_sh.uniji/auth/login`,
`_sh.uniji/auth/logout` and the `auth` topic. Specified in
[accounts.md](./accounts.md#an-agents-sign-in).

**`sh.uniji/directories`**: that the server serves `_sh.uniji/directory/list`, so a client
can browse the host for a new session's `cwd`. What a client offers without
it: [directories.md](./directories.md#capability).

**`sh.uniji/push`**: that the server serves `_sh.uniji/push/register` and reads
`_sh.uniji/client/presence`. A server that does not advertise it answers the method
`-32601`. Its members, the bounds a register is
refused past among them, are specified in [push.md](./push.md#capability).
