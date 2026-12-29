# Servers

A server may serve the sessions of other servers beside its own, over the
connection its client already holds. This page specifies the `sh.uniji/backends`
capability, which lists them, the `backend` of an advertised agent, which names
one, and the `_sh.uniji/backend/changed` notification, by which a client reads
whether each one answers.

On this page **the server** is the one the connection reaches, and **a listed
server** is an entry of its list: itself, or one whose sessions it serves.

ACP has no counterpart: an ACP connection reaches one agent, and its state is the
connection's.

## Capability

Every server advertises `sh.uniji/backends` in `capabilities._meta`
([initialization.md](./initialization.md#the-servers-capabilities)): an array of
[listed servers](#a-listed-server).

- The server MUST list itself first. One that serves no other lists itself alone.
- It MUST list every other server whose sessions it serves, one it does not reach
  included, so that a client can name what is missing.
- The set does not change while a connection stays open. The state of each does.
- A client that finds the key absent, or cannot decode it, reads one server, the
  one it is connected to, as live as the connection is.

Each agent under `sh.uniji/agents` names the listed server that runs it by id, in
`backend`. A session reaches its server through its row's `agent`. An agent whose
`backend` is absent, or is not listed, runs on the server itself. The agents of a
listed server that is `down` stay listed as last known, each `available: false`, so
that its sessions' rows still name their server. A client SHOULD read
[`_sh.uniji/agent/list`](./initialization.md#the-servers-capabilities) again when a listed
server turns `live`: one first reached after the `initialize` result had no agent
in it.

## A listed server

| Entry | Type | Default | Limit | |
| --- | --- | --- | --- | --- |
| `id` | string | required | unique in the list | What an agent's `backend` and another entry's `via` name. Stable across restarts |
| `name` | string | required | | What a person is shown for it. Display only |
| `kind` | string | required | | What the server is, spelled in lowercase letters, digits and dashes. A client that does not know it marks the server as it marks any other |
| `link` | string | required | `live`, `reconnecting`, `restarting`, `down` | The server's link to it. [Below](#link) |
| `since` | integer | absent while `live` | Unix epoch milliseconds | When it stopped being `live`. It does not move while `link` goes from one other value to the next |
| `reason` | string | absent | | Why it is not `live`, written for a person |
| `away` | boolean | absent: `false` | | It is `down` because it is closed, and nothing is wrong. The server still looks for it |
| `via` | string | absent: the server reaches it itself | an `id` in the list | The listed server it is reached through. Its state is then the worse of its own and that one's |
| `capabilities` | [`AgentCapabilities`](./initialization.md#the-servers-capabilities) | absent: [below](#capabilities) | | What the server serves of its sessions and agents |

### `link`

| `link` | The server |
| --- | --- |
| `live` | Reaches it, and what it serves of it is current |
| `reconnecting` | Is trying to reach it, or waits for its first answer |
| `restarting` | Was told it is [stopping](./transports.md#a-server-that-stops), and has not lost it yet or expects it back |
| `down` | Does not reach it. It may still look for it, and tell the client when it is `live` |

- A client MUST read a value it does not know as `down`.
- A client SHOULD NOT report an `away` server as a failure: a program a person closed is
  no outage. It says so where the person looks at that server, or at a session of its.
- The server's own entry is always `live`: a server that is not cannot say so.
- The sessions of a listed server that is not `live` stay listed, as last known
  ([session-setup.md](./session-setup.md#listing-sessions)), and a request to
  one of them may be refused. A client keeps their rows and says which server is
  missing.

`link` is a fact about a whole server. One agent that cannot run says so with
its `available` and `remedy`.

### `capabilities`

Two listed servers rarely serve the same features, so each entry but the server's
own says what is served of that one, in the shape `initialize`'s `capabilities`
has:

- The server's own entry carries none: its capabilities are the connection's, in
  the `initialize` result.
- On any other entry, the server MUST send them once it has learned them, and
  keeps the last known ones while that server is not `live`. A client reads an
  entry without them as a listed server that serves nothing optional.
- They hold only what the server passes on to that listed server: its
  `session` capabilities, and of Uniji's `sh.uniji/home`,
  `sh.uniji/defaultCwd`, `sh.uniji/upstream`, `sh.uniji/upload`,
  `sh.uniji/fetch`, `sh.uniji/directories` and `sh.uniji/accounts`. A request outside them is the
  server's own to answer, and is read from the connection's capabilities:
  `_sh.uniji/subscribe`, `_sh.uniji/agent/list`, push, and signing in.
- For a session or an agent, a client MUST read these from the entry of the
  listed server that runs it, and MUST NOT offer there what only the connection
  advertises.

The connection's `sh.uniji/accounts`, and the `accounts` topic, are advertised
when any listed server reports accounts. To a caller that declares no
`sh.uniji/initialize`, and so reads no entry, the connection's capabilities are
only what every listed server it reached serves.

## When a link changes

```json
{"jsonrpc": "2.0", "method": "_sh.uniji/backend/changed", "params": {
  "backend": {"id": "build-host", "name": "Build host", "kind": "example",
              "link": "down", "since": 1758870200000,
              "reason": "the connection closed"}
}}
```

| `_sh.uniji/backend/changed` | In | Type | Default | Limit |
| --- | --- | --- | --- | --- |
| `backend` | params | [listed server](#a-listed-server) | required | |

One listed server's whole current state, sent when it changes.

- A server MUST send it to every connection that declared
  `sh.uniji/initialize`, whatever it subscribed to. It belongs to no topic and
  carries no `seq` ([subscriptions.md](./subscriptions.md#sequence-numbers)):
  the list in the `initialize` result is its snapshot, and the connection's
  stream starts at that result, so no change falls between the two.
- It MUST NOT send one before that result, which reflects what it would have
  said.
- A client replaces the entry it holds under that `id`, and ignores one whose
  `id` it was not given. It keeps none across connections, and reads the list
  again on each.
- One change to a listed server changes every one whose `via` names it, and only
  the one that changed is sent.
- A translator MAY send it for its own entry when its link to the server it speaks
  to moves after the handshake, with `link` and `reason` and no `since`. A server
  that lists it takes `link` and `reason` onto that server's entry, dates `since`
  from the first move away from `live`, and sends its own change to its clients.
  The entry keeps its rows through it.
